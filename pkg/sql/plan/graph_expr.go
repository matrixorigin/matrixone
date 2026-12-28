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
	"reflect"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// graphValues resolves the per-match values a GRAPH_TABLE expression reads
// into relational expressions of one consumer: a branch, or the query over the
// union of branches.
type graphValues interface {
	// scoped leaves a declared qualifier to SQL. local is a hint for slot
	// allocation and start placement in the first plan only.
	scoped(name *tree.UnresolvedName, local bool)
	// property reads the property reference "variable.property".
	property(name *tree.UnresolvedName) (tree.Expr, error)
	// propertyExists evaluates PROPERTY_EXISTS(variable, property).
	propertyExists(variable, property string) (tree.Expr, error)
	// matchNumber evaluates MATCHNUM().
	matchNumber() (tree.Expr, error)
	// pathLength evaluates PATH_LENGTH(path).
	pathLength(path string) (tree.Expr, error)
}

// graphProbeValues leaves every value unresolved. It lets a rewrite validate
// an expression and find its aggregates, windows and subqueries.
type graphProbeValues struct {
	ctx   context.Context
	paths map[string]bool // declared path variables
}

func (graphProbeValues) scoped(*tree.UnresolvedName, bool)                     {}
func (graphProbeValues) property(name *tree.UnresolvedName) (tree.Expr, error) { return name, nil }

func (graphProbeValues) propertyExists(_, _ string) (tree.Expr, error) { return graphBool(true), nil }

func (graphProbeValues) matchNumber() (tree.Expr, error) { return graphInt(0), nil }

func (v graphProbeValues) pathLength(path string) (tree.Expr, error) {
	if !v.paths[path] {
		return nil, moerr.NewInvalidInputf(v.ctx, "unknown graph path variable %s", path)
	}
	return graphInt(0), nil
}

// graphExprRewriter rewrites the graph property references of one GRAPH_TABLE
// expression. It walks a closed set of node kinds and rejects any other kind
// by name. A declared qualifier reaches the binder as written.
//
// Outside subqueries every name must be a qualified property reference.
// Inside subqueries only undeclared graph qualifiers are rewritten. The
// binder resolves the rest using the SQL scopes it actually builds.
type graphExprRewriter struct {
	ctx       context.Context
	values    graphValues
	variables map[string]*graphVariableDomain
	inColumns bool              // MATCHNUM is available only in COLUMNS
	inTableFn bool              // inside the arguments of a table function
	shadow    []map[string]bool // table names of the enclosing subquery blocks
	// shadowed counts, for each graph variable, the blocks in shadow that
	// declare a table of its name, so that a name is looked up once and not
	// in every enclosing block.
	shadowed map[string]int
	wide     map[string]int    // names of the enclosing statements
	top      *[]*tree.Subquery // outermost subqueries of a restricted predicate
	// aliases collects every table name any subquery block declares, when
	// the caller allocates it.
	aliases  map[string]bool
	reserved map[string]bool // column names the probe keeps free for SQL references
	// inspect walks an expression in place to see what it reads: every node
	// is put back as it was, also after an error.
	inspect bool

	// Constructs outside any subquery, which need the union of branches.
	sawAggregate, sawWindow, sawMatchNumber bool
	sawSubquery                             bool
	sawVolatile                             bool // a function that can change between calls
}

// enter opens a subquery block, and leave closes the innermost one.
func (r *graphExprRewriter) enter(scope map[string]bool) {
	r.shadow = append(r.shadow, scope)
}

func (r *graphExprRewriter) leave() {
	last := len(r.shadow) - 1
	for name := range r.shadow[last] {
		if r.shadowed[name]--; r.shadowed[name] == 0 {
			delete(r.shadowed, name)
		}
	}
	r.shadow = r.shadow[:last]
}

// hide declares a table name in a subquery block. It shadows a graph variable
// of the same name inside that block. Only the names of graph variables are
// kept in the block's scope: no other name changes how a reference is read.
func (r *graphExprRewriter) hide(scope map[string]bool, name string) {
	name = strings.ToLower(name)
	if r.aliases != nil {
		r.aliases[name] = true
	}
	if _, variable := r.variables[name]; !variable || scope[name] {
		return
	}
	scope[name] = true
	if r.shadowed == nil {
		r.shadowed = make(map[string]int)
	}
	r.shadowed[name]++
}

// errGraphInspect ends an inspection that cannot succeed. An inspection only
// needs to know that the walk failed, so it skips building the message, which
// can format a large expression.
var errGraphInspect = moerr.NewInternalErrorNoCtx("GRAPH_TABLE inspection failed")

// fail returns the error build makes, or errGraphInspect when inspecting.
func (r *graphExprRewriter) fail(build func() error) error {
	if r.inspect {
		return errGraphInspect
	}
	return build()
}

// rewriteGraphExpr rewrites a copy of e and leaves e unchanged.
func (r *graphExprRewriter) rewriteGraphExpr(e tree.Expr) (tree.Expr, error) {
	if e == nil {
		return nil, nil
	}
	visited := make(map[treeClonePointer]reflect.Value)
	cloned := cloneTreeValue(reflect.ValueOf(e), visited).Interface().(tree.Expr)
	rewritten, err := r.expr(cloned)
	if err == nil && r.reserved != nil && r.sawSubquery {
		// SQL references can reach through multiple generated SELECTs. The
		// clone includes nested GRAPH_TABLEs, whose own variable scopes the
		// rewriter deliberately skips. Reserve their quoted names too.
		for key, node := range visited {
			if key.typ == reflect.TypeFor[*tree.UnresolvedName]() {
				name := node.Interface().(*tree.UnresolvedName)
				if !name.Star {
					r.reserved[strings.ToLower(name.ColName())] = true
				}
			}
		}
	}
	return rewritten, err
}

// inspectGraphExpr walks e in place, without the copy a rewrite takes, for
// what the values and the rewriter's flags record. It leaves e unchanged.
func (r *graphExprRewriter) inspectGraphExpr(e tree.Expr) error {
	r.inspect = true
	_, err := r.expr(e)
	return err
}

// graphFunctions are the SQL/PGQ and vendor functions over graph elements,
// matches and paths outside the subset. MATCHNUM, PROPERTY_EXISTS and
// PATH_LENGTH are supported and handled before this check.
var graphFunctions = map[string]bool{
	"element_id": true, "vertex_id": true, "edge_id": true, "vertex_equal": true, "edge_equal": true,
	"element_number": true, "path_name": true,
}

func (r *graphExprRewriter) unsupported(e tree.NodeFormatter) error {
	return r.fail(func() error {
		return moerr.NewNotSupportedf(r.ctx, "GRAPH_TABLE expression %s", tree.String(e, dialect.MYSQL))
	})
}

func (r *graphExprRewriter) name(n *tree.UnresolvedName) (tree.Expr, error) {
	if len(r.shadow) == 0 {
		return r.values.property(n)
	}
	if n.Star || n.NumParts != 2 {
		return n, nil
	}
	qualifier := graphVariableName(n)
	domain, ok := r.variables[qualifier]
	if !ok {
		return n, nil
	}
	local := r.shadowed[qualifier] > 0
	// In case-sensitive mode an unrelated FROM in another branch must
	// not change a previously rewritten A.id into a lookup for an alias
	// that the binder only knows as a. Local names already use SQL lookup.
	if local || r.wide[qualifier] > 0 && (len(domain.spellings) == 0 || slices.Contains(domain.spellings, n.TblName())) {
		if branch, ok := r.values.(graphBranchValues); ok && branch.refs == nil {
			return nil, moerr.NewInternalError(r.ctx, "unexpected subquery in GRAPH_TABLE branch")
		}
		r.values.scoped(n, local)
		return n, nil
	}
	if err := r.checkTableFunctionArgument(n); err != nil {
		return nil, err
	}
	return r.values.property(n)
}

// checkTableFunctionArgument rejects a graph value in the arguments of a
// table function. MatrixOne evaluates table function arguments that read an
// enclosing query only through CROSS APPLY over a table of the same query.
func (r *graphExprRewriter) checkTableFunctionArgument(e tree.NodeFormatter) error {
	if !r.inTableFn {
		return nil
	}
	return r.fail(func() error {
		return moerr.NewNotSupportedf(r.ctx, "GRAPH_TABLE value %s in the arguments of a table function", tree.String(e, dialect.MYSQL))
	})
}

func (r *graphExprRewriter) each(exprs []tree.Expr) error {
	for i, e := range exprs {
		rewritten, err := r.expr(e)
		if err != nil {
			return err
		}
		exprs[i] = rewritten
	}
	return nil
}

// expr rewrites e. When inspecting, it returns e itself, so that its parent
// keeps it.
func (r *graphExprRewriter) expr(e tree.Expr) (tree.Expr, error) {
	rewritten, err := r.rewrite(e)
	if r.inspect {
		return e, err
	}
	return rewritten, err
}

func (r *graphExprRewriter) rewrite(e tree.Expr) (tree.Expr, error) {
	var err error
	switch v := e.(type) {
	case nil:
		return nil, nil
	case *tree.UnresolvedName:
		return r.name(v)
	case *tree.NumVal, *tree.StrVal, *tree.ParamExpr, *tree.VarExpr, *tree.TimeUnitExpr, *tree.IntervalExpr:
		if iv, ok := v.(*tree.IntervalExpr); ok {
			iv.Expr, err = r.expr(iv.Expr)
		}
		return e, err
	case *tree.ParenExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.UnaryExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.NotExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.IsNullExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.IsNotNullExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.IsTrueExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.IsNotTrueExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.IsFalseExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.IsNotFalseExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.IsUnknownExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.IsNotUnknownExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.CastExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.CollateExpr:
		v.Expr, err = r.expr(v.Expr)
	case *tree.BinaryExpr:
		if v.Left, err = r.expr(v.Left); err == nil {
			v.Right, err = r.expr(v.Right)
		}
	case *tree.AndExpr:
		if v.Left, err = r.expr(v.Left); err == nil {
			v.Right, err = r.expr(v.Right)
		}
	case *tree.OrExpr:
		if v.Left, err = r.expr(v.Left); err == nil {
			v.Right, err = r.expr(v.Right)
		}
	case *tree.XorExpr:
		if v.Left, err = r.expr(v.Left); err == nil {
			v.Right, err = r.expr(v.Right)
		}
	case *tree.ComparisonExpr:
		if v.Left, err = r.expr(v.Left); err == nil {
			if v.Right, err = r.expr(v.Right); err == nil && v.Escape != nil {
				v.Escape, err = r.expr(v.Escape)
			}
		}
	case *tree.RangeCond:
		if v.Left, err = r.expr(v.Left); err == nil {
			if v.From, err = r.expr(v.From); err == nil {
				v.To, err = r.expr(v.To)
			}
		}
	case *tree.Tuple:
		err = r.each(v.Exprs)
	case *tree.CaseExpr:
		if v.Expr, err = r.expr(v.Expr); err != nil {
			return nil, err
		}
		for _, w := range v.Whens {
			if w.Cond, err = r.expr(w.Cond); err != nil {
				return nil, err
			}
			if w.Val, err = r.expr(w.Val); err != nil {
				return nil, err
			}
		}
		v.Else, err = r.expr(v.Else)
	case *tree.FuncExpr:
		return r.funcExpr(v)
	case *tree.Subquery:
		if r.top != nil && len(r.shadow) == 0 && !r.inspect {
			*r.top = append(*r.top, v)
		}
		r.sawSubquery = true
		err = r.subquery(v.Select)
	default:
		return nil, r.unsupported(e)
	}
	if err != nil {
		return nil, err
	}
	return e, nil
}

func (r *graphExprRewriter) funcExpr(f *tree.FuncExpr) (tree.Expr, error) {
	name := ""
	if ref, ok := f.Func.FunctionReference.(*tree.UnresolvedName); ok {
		name = strings.ToLower(ref.ColName())
	}
	switch {
	case name == "matchnum" || name == "property_exists" || name == "path_length":
		if err := r.checkTableFunctionArgument(f); err != nil {
			return nil, err
		}
		switch name {
		case "matchnum":
			return r.matchNumber(f)
		case "path_length":
			return r.pathLength(f)
		}
		return r.propertyExists(f)
	case graphFunctions[name]:
		return nil, r.fail(func() error {
			return moerr.NewNotSupportedf(r.ctx, "GRAPH_TABLE graph function %s", tree.String(f, dialect.MYSQL))
		})
	}
	r.sawVolatile = r.sawVolatile || name == "" || function.GetFunctionIsVolatileOrRealTimeRelatedByName(name)
	// The binder treats an aggregate with OVER as a window function.
	window := f.WindowSpec != nil || (name != "" && function.GetFunctionIsWinFunByName(name) && !function.GetFunctionIsAggregateByName(name))
	if len(r.shadow) == 0 {
		if window {
			r.sawWindow = true
		} else if name != "" && function.GetFunctionIsAggregateByName(name) {
			r.sawAggregate = true
		}
	}
	if err := r.each(f.Exprs); err != nil {
		return nil, err
	}
	if err := r.orderBy(f.OrderBy); err != nil {
		return nil, err
	}
	if err := r.windowSpec(f.WindowSpec); err != nil {
		return nil, err
	}
	return f, nil
}

func (r *graphExprRewriter) windowSpec(w *tree.WindowSpec) error {
	if w == nil {
		return nil
	}
	if err := r.each(w.PartitionBy); err != nil {
		return err
	}
	if err := r.orderBy(w.OrderBy); err != nil {
		return err
	}
	if w.Frame == nil {
		return nil
	}
	for _, bound := range []*tree.FrameBound{w.Frame.Start, w.Frame.End} {
		if bound == nil || bound.Expr == nil {
			continue
		}
		rewritten, err := r.expr(bound.Expr)
		if err != nil {
			return err
		}
		bound.Expr = rewritten
	}
	return nil
}

func plainGraphCall(f *tree.FuncExpr, args int) bool {
	return len(f.Exprs) == args && f.WindowSpec == nil && f.Type == tree.FUNC_TYPE_DEFAULT && len(f.OrderBy) == 0
}

// matchNumber evaluates MATCHNUM(), a number unique to each match. Matches
// are numbered after every predicate, so it is available only in COLUMNS.
func (r *graphExprRewriter) matchNumber(f *tree.FuncExpr) (tree.Expr, error) {
	if !plainGraphCall(f, 0) {
		return nil, r.fail(func() error {
			return moerr.NewInvalidInputf(r.ctx, "GRAPH_TABLE %s: MATCHNUM takes no arguments", tree.String(f, dialect.MYSQL))
		})
	}
	if !r.inColumns {
		return nil, r.fail(func() error {
			return moerr.NewNotSupportedf(r.ctx, "GRAPH_TABLE %s outside COLUMNS", tree.String(f, dialect.MYSQL))
		})
	}
	r.sawMatchNumber = true
	return r.values.matchNumber()
}

// propertyExists evaluates PROPERTY_EXISTS(variable, property): whether the
// element bound to the variable exposes the property.
func (r *graphExprRewriter) propertyExists(f *tree.FuncExpr) (tree.Expr, error) {
	if plainGraphCall(f, 2) {
		element, ok1 := f.Exprs[0].(*tree.UnresolvedName)
		property, ok2 := f.Exprs[1].(*tree.UnresolvedName)
		if ok1 && ok2 && element.NumParts == 1 && property.NumParts == 1 && !element.Star && !property.Star {
			// An inspection reads only the variable.
			name := ""
			if !r.inspect {
				name = strings.ToLower(property.ColName())
			}
			return r.values.propertyExists(strings.ToLower(element.ColName()), name)
		}
	}
	return nil, r.fail(func() error {
		return moerr.NewInvalidInputf(r.ctx, "GRAPH_TABLE %s: PROPERTY_EXISTS takes a graph variable and a property name", tree.String(f, dialect.MYSQL))
	})
}

// pathLength evaluates PATH_LENGTH(path): the number of edges of the path.
func (r *graphExprRewriter) pathLength(f *tree.FuncExpr) (tree.Expr, error) {
	if plainGraphCall(f, 1) {
		if path, ok := f.Exprs[0].(*tree.UnresolvedName); ok && path.NumParts == 1 && !path.Star {
			// An inspection ends at a path, whatever its name.
			name := ""
			if !r.inspect {
				name = strings.ToLower(path.ColName())
			}
			return r.values.pathLength(name)
		}
	}
	return nil, r.fail(func() error {
		return moerr.NewInvalidInputf(r.ctx, "GRAPH_TABLE %s: PATH_LENGTH takes a path variable", tree.String(f, dialect.MYSQL))
	})
}

// graphElementPathError rejects a path in an element predicate, which is
// checked before its path is complete.
func graphElementPathError(ctx context.Context, path string) error {
	return moerr.NewNotSupportedf(ctx, "GRAPH_TABLE path_length(%s) in an element predicate", path)
}
