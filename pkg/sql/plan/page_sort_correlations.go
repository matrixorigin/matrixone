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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// pageTableFunctionSource unwraps single-source parentheses/joins. A
// multi-source join is not one table-function output contract.
func pageTableFunctionSource(te tree.TableExpr) *tree.TableFunction {
	for te != nil {
		switch v := te.(type) {
		case *tree.TableFunction:
			return v
		case *tree.ParenTableExpr:
			te = v.Expr
		case *tree.JoinTableExpr:
			if v.Right != nil {
				return nil
			}
			te = v.Left
		default:
			return nil
		}
	}
	return nil
}

// tableFunctionOutputNames obtains headings from the same column definitions
// used by FUNCTION_SCAN binding. No argument binding, execution or
// speculative evaluation is involved; catalog-driven schemas use the same
// source resolution as the actual binder. Unknown/data-dependent
// contracts aren't negative ownership evidence.
func (builder *QueryBuilder) tableFunctionOutputNames(tf *tree.TableFunction) []string {
	if tf == nil || tf.Func == nil {
		return nil
	}
	id := tf.Id()
	// The real binder dispatches registered functions before built-ins.
	if _, registered := planplugin.TableFunc(id); registered {
		return nil
	}
	var defs []*plan.ColDef
	switch id {
	case "generate_series":
		// Endpoint types specialize the result type, never its heading.
		defs = generateSeriesColDefs(types.T_int64.ToType())
	case "generate_random_int64":
		defs = generateRandomInt64ColDefs()
	case "generate_random_float64":
		defs = generateRandomFloat64ColDefs()
	case "unnest":
		defs = defaultColDefs
	case "current_account":
		defs = currentAccountColDefs()
	case "mo_current_roles":
		defs = currentRolesColDefs
	case "processlist", "mo_sessions":
		defs = processlistColDefs()
	case "meta_scan":
		defs = MetaColDefs
	case "metadata_scan":
		defs = MetadataScanColDefs
	case "table_stats":
		defs = TableStatsColDefs
	case "mo_check_constraints":
		defs = checkConstraintsColDefs
	case "load_file_chunks":
		defs = loadFileChunksColDefs
	case indexFileChunksFuncName:
		defs = indexFileChunksColDefs
	case "parse_jsonl_data", "parse_jsonl_file":
		opts, err := parseJsonlDeclaredOptions(context.Background(), id, tf.Func.Exprs)
		if err != nil {
			return nil
		}
		defs, err = buildTVFColDefs(context.Background(), opts)
		if err != nil {
			return nil
		}
	case "esql_tvf", "sql_tvf":
		args := tf.Func.Exprs
		if len(args) == 0 || len(args) > 3 {
			return nil
		}
		if len(args) == 1 {
			defs = foreignTVFDefaultColDefs()
		} else if lit, ok := args[1].(*tree.NumVal); ok {
			if lit.ValType == tree.P_null {
				defs = foreignTVFDefaultColDefs()
			} else {
				opts, err := parseTVFColumnSchema(context.Background(), lit.String())
				if err != nil {
					return nil
				}
				defs, err = buildTVFColDefs(context.Background(), opts)
				if err != nil {
					return nil
				}
			}
		} else {
			return nil
		}
	case "mo_locks":
		return pageOutputNames(MoLocksColNames)
	case "mo_configurations":
		return pageOutputNames(MoConfigColNames)
	case "mo_transactions":
		return pageOutputNames(MoTransactionsColNames)
	case "mo_cache":
		return pageOutputNames(MoCacheColNames)
	case "stage_list":
		defs = stageListColDefs
	case "desc_file":
		defs = descFileColDefs
	case "moplugin_table":
		defs = pluginColdefs
	case moChangedTablesName:
		defs = moChangedTablesColDefs()
	case "change_watermark":
		defs = changeWatermarkColDefs()
	case "table_changes":
		defs = builder.tableChangesDeclaredColDefs(tf)
	case "mo_index_stats":
		defs = indexStatsColDefs()
	case subscriptionTablesFunctionName:
		defs = subscriptionTablesColDefs
	case subscriptionColumnsFunctionName:
		defs = subscriptionColumnsColDefs
	case ViewColumnsFunctionName, SubscriptionViewColumnsFunctionName:
		defs = viewColumnsColDefs()
	case PropertyGraphMetadataFunctionName:
		defs = propertyGraphMetadataColDefs()
	case "json_table":
		if tf.JSONTable == nil {
			return nil
		}
		// The declared leaves (including nested paths) are the binder's
		// complete output contract. Path/default/type validation remains
		// exclusively with the real binder.
		var names []string
		var appendNames func([]*tree.JSONTableColumn)
		appendNames = func(columns []*tree.JSONTableColumn) {
			for _, col := range columns {
				if col.Kind == "nested" {
					appendNames(col.Children)
				} else {
					names = append(names, strings.ToLower(col.Name))
				}
			}
		}
		appendNames(tf.JSONTable.Columns)
		return names
	default:
		return nil
	}
	names := make([]string, 0, len(defs))
	for _, col := range defs {
		if col == nil || col.Hidden || col.Name == "" {
			return nil
		}
		names = append(names, strings.ToLower(col.Name))
	}
	return names
}

// Copy names before prefix renaming; system-view name arrays are shared
// with their actual binder and must never be modified by the proof.
func pageOutputNames(source []string) []string {
	names := make([]string, len(source))
	for i, name := range source {
		if name == "" {
			return nil
		}
		names[i] = strings.ToLower(name)
	}
	return names
}

// FUNCTION_SCAN uses addBinding's positional prefix rename, not the
// derived-table full-arity rename. The unrenamed suffix is still local.
func (builder *QueryBuilder) pageTableFunctionAliasNames(tf *tree.TableFunction, aliases tree.IdentifierList) []string {
	names := builder.tableFunctionOutputNames(tf)
	if len(aliases) > len(names) {
		return nil
	}
	for i, alias := range aliases {
		names[i] = strings.ToLower(string(alias))
	}
	return names
}

type pageSuffix[S any] struct {
	orders tree.OrderBy
	limit  *tree.Limit
	scope  S
}

// peelPageSuffixes shares the binding boundary between the capture and
// correlation walks. Each WITH extends the previous scope without mutating
// it. Returning false from enter stops the walk on an already proven capture.
func peelPageSuffixes[S any](sel *tree.Select, scope S, enter func(*tree.With, S) (S, bool)) (*tree.Select, S, []pageSuffix[S]) {
	var pages []pageSuffix[S]
	add := func(orders tree.OrderBy, limit *tree.Limit) {
		if len(orders) != 0 || limit != nil {
			pages = append(pages, pageSuffix[S]{orders, limit, scope})
		}
	}
	for {
		if sel.With != nil {
			var ok bool
			if scope, ok = enter(sel.With, scope); !ok {
				return nil, scope, nil
			}
		}
		add(sel.OrderBy, sel.Limit)
		paren, ok := sel.Select.(*tree.ParenSelect)
		if !ok || paren.Select == nil {
			break
		}
		sel = paren.Select
	}
	if values, ok := sel.Select.(*tree.ValuesStatement); ok {
		add(values.OrderBy, values.Limit)
	}
	// bindSelect flattens one suffix into the innermost scope. Composed
	// pages retain their authored scopes and bind from the inside out.
	if len(pages) == 1 {
		pages[0].scope = scope
	}
	slices.Reverse(pages)
	return sel, scope, pages
}

// visitPageScalarFreeNames finds scalar references that are not owned by any
// intervening SELECT. The caller must still prove ownership in the page's
// subject. Unknown local output contracts are deliberately not negative
// ownership evidence. References crossing an unproved local scope stay
// authored: the page can provide a deferred subject lookup that the real
// binder reaches only after attempting the local bindings.
func visitPageScalarFreeNames(
	stmt tree.SelectStatement,
	orderScopes []*tree.With,
	columns func(tree.TableExpr, []*tree.With) []string,
	reserved map[string]struct{},
	visit func(*tree.UnresolvedName),
	uncertain func(*tree.UnresolvedName),
) {
	type scope struct {
		cols, quals map[string]struct{}
		incomplete  bool
	}
	type declaration struct {
		withs  []*tree.With
		frames []scope
	}
	// Only definitions authored inside this scalar belong to the order
	// expression being cloned and rewritten. An enclosing WITH is visible
	// for output lookup but its authored body is not a scalar dependency.
	declarations := make(map[*tree.CTE]declaration)
	scanned := make(map[*tree.CTE]bool)
	var scan func(tree.SelectStatement, []*tree.With, []scope, *tree.Select, bool)
	scanDefinition := func(table *tree.TableName, withs []*tree.With) {
		if table.SchemaName != "" {
			return
		}
		for _, w := range withs {
			if w == nil {
				continue
			}
			for _, cte := range w.CTEs {
				if cte == nil || cte.Name == nil || cte.Name.Alias != table.ObjectName {
					continue
				}
				// Stop at the first visible definition even when its
				// body belongs to an enclosing (nonrewritable) scope.
				decl, local := declarations[cte]
				if local && !scanned[cte] {
					scanned[cte] = true // recursive feedback and repeated readers
					if body, ok := cte.Stmt.(tree.SelectStatement); ok {
						scan(body, decl.withs, decl.frames, nil, true)
					}
				}
				return
			}
		}
	}
	scanExpr := func(expr tree.Expr, withs []*tree.With, frames []scope, collect bool) {
		if expr == nil {
			return
		}
		walkGroupingSetOrderByExpr(expr, func(e tree.Expr) bool {
			switch n := e.(type) {
			case *tree.Subquery:
				scan(n.Select, withs, frames, nil, collect)
				return false
			case *tree.UnresolvedName:
				if !collect || n.Star || n.NumParts < 1 || n.NumParts > 3 || n.CStrParts[0] == nil ||
					n.NumParts >= 2 && n.CStrParts[1] == nil || n.NumParts == 3 && n.CStrParts[2] == nil {
					return true
				}
				// A table spelling alone does not prove database namespace
				// ownership. Keep a fully qualified reference authored,
				// regardless of local schema inference, and let the actual
				// nested binder consult its local namespace before the page.
				if n.NumParts == 3 {
					uncertain(n)
					return true
				}
				// Do not decide ownership, or rename the reference, if
				// any intervening source contract is incomplete. The
				// actual binder will still resolve local columns and
				// report local ambiguity before reaching the page.
				for _, frame := range frames {
					if frame.incomplete {
						uncertain(n)
						return true
					}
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

	scanPage := func(orders tree.OrderBy, limit *tree.Limit, withs []*tree.With, frames []scope, collect bool) {
		for _, order := range orders {
			if order != nil {
				scanExpr(order.Expr, withs, frames, collect)
			}
		}
		if limit != nil {
			scanExpr(limit.Count, withs, frames, collect)
			scanExpr(limit.Offset, withs, frames, collect)
		}
	}

	type suffix = pageSuffix[[]*tree.With]
	scanValues := func(rows []tree.Exprs, withs []*tree.With, frames []scope, pages []suffix, collect bool) {
		// Only suffixes can resolve the VALUES output headings. Each row
		// expression binds before the value scan introduces its columns.
		for _, row := range rows {
			for _, expr := range row {
				scanExpr(expr, withs, frames, collect)
			}
		}
		if len(pages) == 0 {
			return
		}
		names := valuesOutputNames(rows)
		local := scope{incomplete: names == nil, cols: make(map[string]struct{}, len(names))}
		for _, name := range names {
			local.cols[name] = struct{}{}
			reserved[name] = struct{}{}
		}
		inner := append([]scope{local}, frames...)
		for _, page := range pages {
			scanPage(page.orders, page.limit, page.scope, inner, collect)
		}
	}

	scan = func(stmt tree.SelectStatement, withs []*tree.With, frames []scope, owner *tree.Select, collect bool) {
		switch sel := stmt.(type) {
		case *tree.Select:
			inner, withs, pages := peelPageSuffixes(sel, withs, func(w *tree.With, outer []*tree.With) ([]*tree.With, bool) {
				// A lazy definition binds at its declaration site, not
				// inside the FROM of whichever consumer first reads it.
				// Later siblings are not visible; recursive definitions
				// additionally see their own name. Keep the outer frames.
				for i, cte := range w.CTEs {
					if cte == nil {
						continue
					}
					visible := i
					if w.IsRecursive {
						visible++
					}
					prefix := *w
					prefix.CTEs = prefix.CTEs[:visible]
					declarations[cte] = declaration{
						withs:  append([]*tree.With{&prefix}, outer...),
						frames: frames,
					}
				}
				return append([]*tree.With{w}, outer...), true
			})
			switch body := inner.Select.(type) {
			case *tree.SelectClause:
				// The terminal SELECT's own ORDER BY can use its FROM.
				scan(body, withs, frames, inner, collect)
				if len(inner.OrderBy) > 0 || inner.Limit != nil {
					pages = pages[1:]
				}
			case *tree.ValuesClause:
				scanValues(body.Rows, withs, frames, pages, collect)
				return
			case *tree.ValuesStatement:
				scanValues(body.Rows, withs, frames, pages, collect)
				return
			default:
				scan(body, withs, frames, nil, collect)
			}
			// A wrapper or set expression sees output headings only. Defer
			// ownership to the binder instead of using an arm's FROM.
			if len(pages) != 0 {
				output := append([]scope{{incomplete: true}}, frames...)
				for _, page := range pages {
					scanPage(page.orders, page.limit, page.scope, output, collect)
				}
			}

		case *tree.ValuesStatement:
			var pages []suffix
			if len(sel.OrderBy) > 0 || sel.Limit != nil {
				pages = []suffix{{sel.OrderBy, sel.Limit, withs}}
			}
			scanValues(sel.Rows, withs, frames, pages, collect)
		case *tree.ValuesClause:
			scanValues(sel.Rows, withs, frames, nil, collect)
		case *tree.ParenSelect:
			if sel.Select != nil {
				scan(sel.Select, withs, frames, nil, collect)
			}
		case *tree.UnionClause:
			// Each arm has its own local scope. The union-level ORDER owns
			// the set output, not either arm's input.
			scan(sel.Left, withs, frames, nil, collect)
			scan(sel.Right, withs, frames, nil, collect)
		case *tree.SelectClause:
			local := scope{cols: map[string]struct{}{}, quals: map[string]struct{}{}}
			var joinExprs []tree.Expr
			var source func(tree.TableExpr) bool
			source = func(te tree.TableExpr) bool {
				switch tbl := te.(type) {
				case *tree.JoinTableExpr:
					left := source(tbl.Left)
					right := tbl.Right == nil || source(tbl.Right)
					if on, ok := tbl.Cond.(*tree.OnJoinCond); ok {
						joinExprs = append(joinExprs, on.Expr)
					}
					return left && right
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
					if pageTableFunctionSource(tbl.Expr) == nil {
						for _, col := range tbl.As.Cols {
							names = append(names, string(col))
						}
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
				// Dependency lookup is independent of the consumer's
				// output-name proof. A declared CTE has its own lexical
				// scope even when the consumer uses an unprovable relation.
				// Follow every FROM leaf before collecting local names.
				var dependencies func(tree.TableExpr)
				dependencies = func(te tree.TableExpr) {
					switch tbl := te.(type) {
					case *tree.TableName:
						if !isPlaceholderTableName(string(tbl.SchemaName), string(tbl.ObjectName)) {
							scanDefinition(tbl, withs)
						}
					case *tree.AliasedTableExpr:
						dependencies(tbl.Expr)
					case *tree.ParenTableExpr:
						dependencies(tbl.Expr)
					case *tree.JoinTableExpr:
						dependencies(tbl.Left)
						dependencies(tbl.Right)
					case *tree.Select:
						// Look through a derived consumer for declarations
						// without widening the existing direct derived-table
						// correlation proof.
						scan(tbl, withs, frames, nil, false)
					}
				}
				for _, te := range sel.From.Tables {
					dependencies(te)
				}
				for _, te := range sel.From.Tables {
					if !source(te) {
						local.incomplete = true
					}
				}
			}
			inner := append([]scope{local}, frames...)
			for _, ex := range sel.Exprs {
				scanExpr(ex.Expr, withs, inner, collect)
			}
			for _, ex := range joinExprs {
				scanExpr(ex, withs, inner, collect)
			}
			if sel.Where != nil {
				scanExpr(sel.Where.Expr, withs, inner, collect)
			}
			// Named WINDOW declarations are bound even when no OVER
			// expression references them. validateNamedWindowDefinitions
			// binds these authored keys with the owning input's projection
			// binder, without ORDER/HAVING-style output-alias expansion.
			// Use the input frame before adding projected alias shields.
			for _, definition := range sel.Windows {
				if definition == nil || definition.Spec == nil {
					continue
				}
				for _, expr := range definition.Spec.PartitionBy {
					scanExpr(expr, withs, inner, collect)
				}
				for _, order := range definition.Spec.OrderBy {
					if order != nil {
						scanExpr(order.Expr, withs, inner, collect)
					}
				}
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
						scanExpr(ex, withs, inner, collect)
					}
				}
				for _, ex := range sel.GroupBy.GroupingSet {
					scanExpr(ex, withs, inner, collect)
				}
			}
			if sel.Having != nil {
				scanExpr(sel.Having.Expr, withs, inner, collect)
			}
			if owner != nil {
				scanPage(owner.OrderBy, owner.Limit, withs, inner, collect)
			}
		}
	}
	scan(stmt, orderScopes, nil, nil, true)
}

// paginationCarryName is the original binder lookup identity, not merely
// a table/column spelling. A database-qualified reference cannot use a
// same-named relation in another database.
type paginationCarryName struct {
	database, table, column string
}

// paginationCarryBinding is a binding in the actual synthetic page, not
// a rewritten name in the unknown local SELECT. This makes the fallback
// independent of the local schema, including collisions with generated names.
type paginationCarryBinding struct {
	binding        *Binding
	pos            int32
	ambiguous      bool
	ambiguousTable bool
	projectedOnly  bool
	unprojected    bool
}

// Bind the possible dependency against the subject's actual FROM. Only a
// real unique input becomes a value projection. Absent/ambiguous inputs
// carry an inert marker; if the local binder owns the name the marker is
// never consulted, and an ambiguous subject cannot cause an eager error.
func (bc *BindContext) paginationCarryProjection(p tree.PaginationCarryProbe, grouped bool) tree.SelectExpr {
	var binding *Binding
	var ok, ambiguousTable bool
	ambiguous := false
	if p.Qualifier == "" {
		binding, ok = bc.bindingByCol[p.Column]
		ambiguous = ok && binding == nil
	} else {
		binding, ambiguousTable = bc.resolveTableBinding(p.Database, p.Qualifier)
	}
	if binding != nil {
		pos := binding.FindColumn(p.Column)
		if pos >= 0 {
			ref := tree.NewUnresolvedColName(p.Column)
			if p.Qualifier != "" {
				ref.NumParts = 2
				ref.CStrParts[1] = tree.NewCStr(p.Qualifier, bc.lower)
				if p.Database != "" {
					ref.NumParts = 3
					ref.CStrParts[2] = tree.NewCStr(p.Database, bc.lower)
				}
			}
			if !grouped || bc.paginationCarryGroupKey(binding, pos, ref) {
				return tree.SelectExpr{Expr: ref, As: tree.NewCStr(p.ValueAlias, 1)}
			}
		}
		ambiguous = pos == AmbiguousName
	}
	alias := p.MissingAlias
	if ambiguousTable {
		alias = p.AmbiguousTableAlias
	} else if ambiguous {
		alias = p.AmbiguousAlias
	}
	return tree.SelectExpr{Expr: tree.NewNumVal(int64(0), "0", false, tree.P_int64), As: tree.NewCStr(alias, 1)}
}

// Match the actual bound GROUP BY inputs, not the authored spelling.
// Alias/ordinal binding and qualification have finished before this check.
// A same-named column from another binding is not a group key.
func (bc *BindContext) paginationCarryGroupKey(binding *Binding, pos int32, ref *tree.UnresolvedName) bool {
	qualified, err := bc.qualifyColumnNames(ref, NoAlias)
	if err != nil {
		return false
	}
	// A plain input name has the same bound tag/ordinal on both routes.
	// In particular, do not equate a merged USING/coalesce expression
	// with just one of its leaf columns.
	if _, direct := qualified.(*tree.UnresolvedName); direct {
		for _, group := range bc.groups {
			if col := group.GetCol(); col != nil && col.RelPos == binding.tag && col.ColPos == pos {
				return true
			}
		}
	}
	// Merged USING columns and virtual reads can bind an expression
	// instead of a plain ColRef; require the real group's semantic key.
	groupPos, ok := bc.groupByAst[semanticAstKey(qualified)]
	return ok && groupPos >= 0 && int(groupPos) < len(bc.groups)
}

// Record only an already bound visible source column. Use relation tags
// and ordinals, not SQL spelling, so a same-named alias or another database
// cannot substitute for the requested input or widen the DISTINCT keys.
func (bc *BindContext) recordPaginationProjectedCarries(probes []tree.PaginationCarryProbe, selectList tree.SelectExprs) {
	for _, p := range probes {
		if !p.ProjectedOnly {
			continue
		}
		if bc.paginationProjectedCarry == nil {
			bc.paginationProjectedCarry = make(map[paginationCarryName]paginationCarryBinding)
		}
		key := paginationCarryName{database: p.Database, table: p.Qualifier, column: p.Column}
		var binding *Binding
		if p.Qualifier == "" {
			var exists bool
			binding, exists = bc.bindingByCol[p.Column]
			if exists && binding == nil {
				bc.paginationProjectedCarry[key] = paginationCarryBinding{ambiguous: true, projectedOnly: true}
				continue
			}
			if arms := bc.outerUsingCols[p.Column]; len(arms) >= 2 {
				bc.paginationProjectedCarry[key] = bc.paginationMergedUsingProject(selectList, p.Column, arms)
				continue
			}
		} else {
			var ambiguousTable bool
			binding, ambiguousTable = bc.resolveTableBinding(p.Database, p.Qualifier)
			if ambiguousTable {
				bc.paginationProjectedCarry[key] = paginationCarryBinding{ambiguousTable: true, projectedOnly: true}
				continue
			}
		}
		if binding == nil {
			continue
		}
		pos := binding.FindColumn(p.Column)
		if pos == AmbiguousName {
			bc.paginationProjectedCarry[key] = paginationCarryBinding{ambiguous: true, projectedOnly: true}
			continue
		}
		if pos < 0 {
			continue
		}
		if p.Qualifier == "" {
			// The subject owns this name. Its absence from the visible
			// projection must not redirect a scalar to a colliding alias.
			bc.paginationProjectedCarry[key] = paginationCarryBinding{unprojected: true, projectedOnly: true}
		}
		for i, project := range bc.projects {
			if source, ok := transparentOutputSourceExpr(project); ok {
				project = source
			}
			col := project.GetCol()
			if col != nil && col.RelPos == bc.groupTag && col.ColPos >= 0 && int(col.ColPos) < len(bc.groups) {
				col = bc.groups[col.ColPos].GetCol()
			}
			if col != nil && col.RelPos == binding.tag && col.ColPos == pos {
				bc.paginationProjectedCarry[key] = paginationCarryBinding{pos: int32(i), projectedOnly: true}
				break
			}
		}
	}
}

// A merged USING key is the ordered COALESCE of its contributing columns.
// Match the qualified projection's arms by binding and ordinal. A lone arm
// or an output with the same name can have a different value.
func (bc *BindContext) paginationMergedUsingProject(selectList tree.SelectExprs, column string, arms []string) paginationCarryBinding {
	for i, field := range selectList {
		call, ok := unwrapParenExpr(field.Expr).(*tree.FuncExpr)
		if !ok || call.Type != tree.FUNC_TYPE_DEFAULT || call.WindowSpec != nil || len(call.OrderBy) != 0 || len(call.Exprs) != len(arms) {
			continue
		}
		name, ok := call.Func.FunctionReference.(*tree.UnresolvedName)
		if !ok || name.NumParts != 1 || name.ColName() != "coalesce" {
			continue
		}
		matches := true
		for j, arg := range call.Exprs {
			ref, ok := unwrapParenExpr(arg).(*tree.UnresolvedName)
			if !ok || ref.NumParts < 2 {
				matches = false
				break
			}
			source, pos, resolved := resolveColumnIdentity(bc, ref)
			arm := bc.bindingByTable[arms[j]]
			if !resolved || arm == nil || source.tag != arm.tag || pos != arm.FindColumn(column) {
				matches = false
				break
			}
		}
		if matches {
			return paginationCarryBinding{pos: int32(i), projectedOnly: true}
		}
	}
	return paginationCarryBinding{unprojected: true, projectedOnly: true}
}

// Read the subject probe result by its unique internal heading. Exactly
// one heading must exist per probe, even if the input name was ambiguous.
// The probe and wrapper can be independently cloned: no mutable AST-side
// publication or pointer identity is needed.
func (bc *BindContext) installPaginationCarryLookup(c context.Context, probes []tree.PaginationCarryProbe) error {
	if len(bc.bindings) != 1 {
		return moerr.NewInternalError(c, "pagination carry lookup requires one derived input")
	}
	b := bc.bindings[0]
	bc.paginationCarryLookup = make(map[paginationCarryName]paginationCarryBinding, len(probes))
	for _, p := range probes {
		key := paginationCarryName{database: p.Database, table: p.Qualifier, column: p.Column}
		if p.ProjectedOnly {
			// The derived input carries its actual subject context and
			// visible projection order. No private heading is introduced.
			source := bc.builder.ctxByNode[b.nodeId]
			if source == nil || source.paginationProjectedCarry == nil {
				return moerr.NewInternalError(c, "missing DISTINCT pagination projection metadata")
			}
			if projected, ok := source.paginationProjectedCarry[key]; ok {
				if !projected.ambiguous && !projected.ambiguousTable && !projected.unprojected {
					if projected.pos < 0 || int(projected.pos) >= len(b.cols) {
						return moerr.NewInternalError(c, "DISTINCT pagination projection out of range")
					}
					projected.binding = b
				}
				bc.paginationCarryLookup[key] = projected
			}
			continue
		}
		found := 0
		for i, alias := range []string{p.ValueAlias, p.MissingAlias, p.AmbiguousAlias, p.AmbiguousTableAlias} {
			pos := b.FindColumn(alias)
			if pos == NotFound {
				continue
			}
			if pos < 0 {
				return moerr.NewInternalError(c, "ambiguous pagination carry slot")
			}
			found++
			switch i {
			case 0:
				bc.paginationCarryLookup[key] = paginationCarryBinding{binding: b, pos: pos}
			case 2:
				bc.paginationCarryLookup[key] = paginationCarryBinding{ambiguous: true}
			case 3:
				bc.paginationCarryLookup[key] = paginationCarryBinding{ambiguousTable: true}
			}
		}
		if found != 1 {
			return moerr.NewInternalError(c, "invalid pagination carry slot")
		}
	}
	return nil
}
