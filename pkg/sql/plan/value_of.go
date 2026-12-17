// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// valueSelection is f(x).k or f(x).name while f(x) binds; or, with whole,
// a request for all the values of f(x).
type valueSelection struct {
	call  *tree.FuncExpr
	index int64
	name  string
	taken bool
	// values are the values of the call once it binds (nil for a function
	// that returns one value). whole asks the call for all of them: it binds
	// as value 1, or as itself when it returns one value. With learnOnly the
	// binding stops once the values are known.
	whole, learnOnly bool
	values           []function.ReturnValue
}

// errValuesLearned stops the binding of a call whose values were asked for
// with learnOnly.
var errValuesLearned = moerr.NewInternalErrorNoCtx("the values of the call are known")

// bindValueOf binds f(x).k: the call, as value k of its N values. Only a
// function that returns several values has values to pick.
func (b *baseBinder) bindValueOf(node *tree.ValueOf, depth int32, isRoot bool) (*plan.Expr, error) {
	if node.All {
		// The places f(x).* may appear spread it before it binds.
		_, values, err := b.wholeValues(node.Call, depth)
		if err != nil {
			return nil, err
		}
		if values == nil {
			return nil, spreadsOneValue(b.GetContext(), node)
		}
		return nil, moerr.NewInvalidInputf(b.GetContext(), "%s spreads %d values; it can only appear in a select list, an argument list or a row",
			tree.String(node, dialect.MYSQL), len(values))
	}
	sel := &valueSelection{call: node.Call, index: node.Index, name: string(node.Name)}
	outer := b.valueOf
	b.valueOf = sel
	defer func() { b.valueOf = outer }()
	expr, err := b.bindFuncExpr(node.Call, depth, isRoot)
	if err != nil {
		return nil, err
	}
	if !sel.taken {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "%s returns one value; %s picks one of several",
			tree.String(node.Call, dialect.MYSQL), tree.String(node, dialect.MYSQL))
	}
	if b.ctx != nil {
		if b.ctx.callValues == nil {
			b.ctx.callValues = make(map[string][]function.ReturnValue)
		}
		b.ctx.callValues[semanticAstKey(node.Call)] = sel.values
	}
	return expr, nil
}

func spreadsOneValue(ctx context.Context, node *tree.ValueOf) error {
	return moerr.NewInvalidInputf(ctx, "%s returns one value; %s spreads several",
		tree.String(node.Call, dialect.MYSQL), tree.String(node, dialect.MYSQL))
}

// bindWholeCall binds call where a row is accepted. A call of a function
// that returns N values binds as its value 1 and yields the N values; any
// other call binds as itself and yields none.
func (b *baseBinder) bindWholeCall(call *tree.FuncExpr, depth int32) (*plan.Expr, []function.ReturnValue, error) {
	sel := &valueSelection{call: call, whole: true}
	outer := b.valueOf
	b.valueOf = sel
	defer func() { b.valueOf = outer }()
	expr, err := b.impl.BindExpr(call, depth, false)
	if err != nil {
		return nil, nil, err
	}
	return expr, sel.values, nil
}

// wholeValues learns the values of call where a row is accepted. When an
// f(x).k of the same call was bound in this block (a GROUP BY key, say), its
// values are known and nothing binds: each item then binds on its own and
// meets its group key as when written by hand; first is nil. Otherwise the
// call binds in place, as bindWholeCall does.
func (b *baseBinder) wholeValues(call *tree.FuncExpr, depth int32) (first *plan.Expr, values []function.ReturnValue, err error) {
	if b.ctx != nil {
		if values := b.ctx.callValues[semanticAstKey(call)]; values != nil {
			return nil, values, nil
		}
	}
	return b.bindWholeCall(call, depth)
}

// boundAst is an expression bound while the binder learned whether it is a
// row. It formats as its AST, and binds again to what was bound: so binding
// the rewritten row binds each item once, as written by hand.
type boundAst struct {
	tree.Expr
	expr *plan.Expr
	used bool
}

func (n *boundAst) take() *plan.Expr {
	if n.used {
		return DeepCopyExpr(n.expr)
	}
	n.used = true
	return n.expr
}

// valueItems is f(x).1, ..., f(x).n, value 1 bound to first unless that is
// nil.
func valueItems(call *tree.FuncExpr, first *plan.Expr, n int) tree.Exprs {
	items := make(tree.Exprs, n)
	for k := 1; k <= n; k++ {
		items[k-1] = tree.NewValueOfIndex(call, int64(k))
	}
	if first != nil {
		items[0] = &boundAst{Expr: items[0], expr: first}
	}
	return items
}

// spreadValues returns exprs with each f(x).* replaced by f(x).1, ...,
// f(x).N; exprs itself when none spreads.
func (b *baseBinder) spreadValues(exprs tree.Exprs, depth int32) (tree.Exprs, error) {
	var out tree.Exprs
	for i, e := range exprs {
		all, ok := e.(*tree.ValueOf)
		if !ok || !all.All {
			if out != nil {
				out = append(out, e)
			}
			continue
		}
		if out == nil {
			out = append(make(tree.Exprs, 0, len(exprs)+1), exprs[:i]...)
		}
		first, values, err := b.wholeValues(all.Call, depth)
		if err != nil {
			return nil, err
		}
		if values == nil {
			return nil, spreadsOneValue(b.GetContext(), all)
		}
		out = append(out, valueItems(all.Call, first, len(values))...)
	}
	if out == nil {
		return exprs, nil
	}
	return out, nil
}

// spreadTuple is tuple with its f(x).* items spread; tuple itself when none
// spreads.
func (b *baseBinder) spreadTuple(tuple *tree.Tuple, depth int32) (*tree.Tuple, error) {
	items, err := b.spreadValues(tuple.Exprs, depth)
	if err != nil || sameExprList(items, tuple.Exprs) {
		return tuple, err
	}
	spread := *tuple
	spread.Exprs = items
	return &spread, nil
}

// spreadArgs is call with its f(x).* arguments spread; call itself when
// none spreads. The arguments of an aggregate or a window function bind in
// a scope of their own, so there the values are learned without binding.
func (b *baseBinder) spreadArgs(call *tree.FuncExpr, name string, depth int32) (*tree.FuncExpr, error) {
	spreads := false
	for _, e := range call.Exprs {
		if all, ok := e.(*tree.ValueOf); ok && all.All {
			spreads = true
			break
		}
	}
	if !spreads {
		return call, nil
	}
	var args tree.Exprs
	var err error
	if call.WindowSpec != nil || b.builder != nil && b.builder.isAggregateName(name) {
		args, err = learnSpreadValues(b.builder, b.ctx, call.Exprs)
	} else {
		args, err = b.spreadValues(call.Exprs, depth)
	}
	if err != nil {
		return nil, err
	}
	spread := *call
	spread.Exprs = args
	if b.valueOf != nil && b.valueOf.call == call {
		// f(g(x).*).k: the selection is of the call that binds.
		b.valueOf.call = &spread
	}
	return &spread, nil
}

// mayReturnValues reports whether e is a call that can return several
// values: a call of a name that is not built in.
func mayReturnValues(e tree.Expr) (*tree.FuncExpr, bool) {
	call, ok := e.(*tree.FuncExpr)
	if !ok {
		return nil, false
	}
	name, ok := call.Func.FunctionReference.(*tree.UnresolvedName)
	return call, ok && !IsReservedFunctionName(strings.ToLower(name.ColName()))
}

// rowOperand is the row an operand of a row comparison stands for: a tuple
// with its f(x).* items spread, or, when other is a row too, a whole call of
// an N-value function as (f(x).1, ..., f(x).N). Any other operand is
// returned as is, or, if it was bound to learn that, as that binding.
func (b *baseBinder) rowOperand(e, other tree.Expr, depth int32) (tree.Expr, error) {
	if tuple, ok := e.(*tree.Tuple); ok {
		return b.spreadTuple(tuple, depth)
	}
	if !isRowOperand(other) {
		return e, nil
	}
	call, ok := mayReturnValues(e)
	if !ok {
		return e, nil
	}
	first, values, err := b.wholeValues(call, depth)
	if err != nil {
		return nil, err
	}
	if values == nil {
		return &boundAst{Expr: call, expr: first}, nil
	}
	return tree.NewTuple(valueItems(call, first, len(values))), nil
}

// isRowOperand reports whether e can be a row: a tuple, a subquery or a
// call that can return several values.
func isRowOperand(e tree.Expr) bool {
	switch e.(type) {
	case *tree.Tuple, *tree.Subquery:
		return true
	}
	_, ok := mayReturnValues(e)
	return ok
}

// rowComparison rewrites the rows of a comparison: whole N-value calls into
// their N values and f(x).* items of tuples into the values they spread, so
// that the tuple comparison binds them. It returns cmp itself when there is
// nothing to rewrite, and never changes cmp.
func (b *baseBinder) rowComparison(cmp *tree.ComparisonExpr, depth int32) (*tree.ComparisonExpr, error) {
	switch cmp.Op {
	case tree.EQUAL, tree.NULL_SAFE_EQUAL, tree.NOT_EQUAL, tree.LESS_THAN, tree.LESS_THAN_EQUAL,
		tree.GREAT_THAN, tree.GREAT_THAN_EQUAL, tree.IN, tree.NOT_IN:
	default:
		return cmp, nil
	}
	left, right := unwrapParenExpr(cmp.Left), unwrapParenExpr(cmp.Right)
	list, isList := right.(*tree.Tuple)
	isList = isList && (cmp.Op == tree.IN || cmp.Op == tree.NOT_IN)
	otherOfLeft := right
	if isList {
		// The left side of IN is a row when the list holds rows.
		otherOfLeft = nil
		for _, item := range list.Exprs {
			if isRowOperand(unwrapParenExpr(item)) {
				otherOfLeft = item
				break
			}
		}
	}
	newLeft, err := b.rowOperand(left, otherOfLeft, depth)
	if err != nil {
		return nil, err
	}
	var newRight tree.Expr
	if isList {
		newRight, err = b.rowList(list, newLeft, depth)
	} else {
		newRight, err = b.rowOperand(right, newLeft, depth)
	}
	if err != nil {
		return nil, err
	}
	if newLeft == left && newRight == right {
		return cmp, nil
	}
	rewritten := *cmp
	rewritten.Left, rewritten.Right = newLeft, newRight
	return &rewritten, nil
}

// rowList is the list of an IN whose left side is left, with each item
// that is a row rewritten as rowOperand does; list itself when none is.
func (b *baseBinder) rowList(list *tree.Tuple, left tree.Expr, depth int32) (tree.Expr, error) {
	if _, ok := left.(*tree.Tuple); !ok {
		return list, nil
	}
	var items tree.Exprs
	for i, item := range list.Exprs {
		item = unwrapParenExpr(item)
		row, err := b.rowOperand(item, left, depth)
		if err != nil {
			return nil, err
		}
		if row != item && items == nil {
			items = append(make(tree.Exprs, 0, len(list.Exprs)), list.Exprs[:i]...)
		}
		if items != nil {
			items = append(items, row)
		}
	}
	if items == nil {
		return list, nil
	}
	rewritten := *list
	rewritten.Exprs = items
	return &rewritten, nil
}

// valueProbeBinder binds a call only to learn its values, in the row scope
// of a query block, where binding it in place is not possible. It refuses
// what a binding would register with the query: an aggregate, a window
// function, a subquery or another user-defined function (whose binding
// records the routine). The call itself stops binding once its values are
// known, before it records anything.
type valueProbeBinder struct {
	*WhereBinder
	call *tree.FuncExpr
}

func (b *valueProbeBinder) refuse() error {
	return moerr.NewInvalidInputf(b.GetContext(),
		"%s.* spreads its values here only when its arguments hold no aggregate, window function, subquery or user-defined function",
		tree.String(b.call, dialect.MYSQL))
}

func (b *valueProbeBinder) BindAggFunc(string, *tree.FuncExpr, int32, bool) (*plan.Expr, error) {
	return nil, b.refuse()
}

func (b *valueProbeBinder) BindWinFunc(string, *tree.FuncExpr, int32, bool) (*plan.Expr, error) {
	return nil, b.refuse()
}

func (b *valueProbeBinder) BindSubquery(*tree.Subquery, bool) (*plan.Expr, error) {
	return nil, b.refuse()
}

// learnValues learns the values of call in the row scope of ctx, binding
// nothing: nil for a call that returns one value.
func learnValues(builder *QueryBuilder, ctx *BindContext, call *tree.FuncExpr) ([]function.ReturnValue, error) {
	probe := &valueProbeBinder{WhereBinder: NewWhereBinder(builder, ctx), call: call}
	probe.impl = probe
	sel := &valueSelection{call: call, whole: true, learnOnly: true}
	probe.valueOf = sel
	if _, err := probe.BindExpr(call, 0, false); err != nil && !errors.Is(err, errValuesLearned) {
		return nil, err
	}
	return sel.values, nil
}

// learnSpreadValues is spreadValues where the items bind later, in a scope
// that is not yet set up: each f(x).* becomes f(x).1, ..., f(x).N.
func learnSpreadValues(builder *QueryBuilder, ctx *BindContext, exprs tree.Exprs) (tree.Exprs, error) {
	out := make(tree.Exprs, 0, len(exprs)+1)
	for _, e := range exprs {
		all, ok := e.(*tree.ValueOf)
		if !ok || !all.All {
			out = append(out, e)
			continue
		}
		values, err := learnValues(builder, ctx, all.Call)
		if err != nil {
			return nil, err
		}
		if values == nil {
			return nil, spreadsOneValue(builder.GetContext(), all)
		}
		for k := range values {
			out = append(out, tree.NewValueOfIndex(all.Call, int64(k+1)))
		}
	}
	return out, nil
}

// spreadSelectValues appends to selectList the values f(x).* spreads in a
// select list: one column each, named by the value name, or f.k when the
// function does not name its values.
func spreadSelectValues(builder *QueryBuilder, ctx *BindContext, selectList tree.SelectExprs, all *tree.ValueOf, as *tree.CStr,
	qualify func(tree.Expr) (tree.Expr, error)) (tree.SelectExprs, error) {
	if as != nil && !as.Empty() {
		return nil, moerr.NewInvalidInputf(builder.GetContext(), "%s spreads several values; it takes no alias", tree.String(all, dialect.MYSQL))
	}
	if _, err := qualify(all); err != nil {
		return nil, err
	}
	call := all.Call
	values, err := learnValues(builder, ctx, call)
	if err != nil {
		return nil, err
	}
	if values == nil {
		return nil, spreadsOneValue(builder.GetContext(), all)
	}
	name := call.Func.FunctionReference.(*tree.UnresolvedName).ColName()
	for k, v := range values {
		heading := v.Name
		if heading == "" {
			heading = name + "." + strconv.Itoa(k+1)
		}
		// A heading, not an alias: as for f(x).k written by hand, ORDER BY,
		// GROUP BY and HAVING do not resolve value names.
		selectList = append(selectList, tree.SelectExpr{
			Expr: tree.NewValueOfIndex(cloneTreeExpr(call).(*tree.FuncExpr), int64(k+1)),
		})
		ctx.appendHeading(heading, headingProvenance{})
	}
	return selectList, nil
}

// takeValueSelection hands the pending f(x).k to the binding of the UDF call
// whose arguments are astArgs, if that call is the one selected from. A call
// nested in the arguments sees nil.
func (b *baseBinder) takeValueSelection(astArgs []tree.Expr) *valueSelection {
	sel := b.valueOf
	if sel == nil || sel.taken || !sameExprList(sel.call.Exprs, astArgs) {
		return nil
	}
	sel.taken = true
	return sel
}

func sameExprList(a, b []tree.Expr) bool {
	if len(a) != len(b) {
		return false
	}
	return len(a) == 0 || &a[0] == &b[0]
}

// selectUdfValue resolves the value a multi-value udf call yields where it is
// bound: sel picks one, and without sel the whole call is an error.
func selectUdfValue(b *baseBinder, name string, udf *function.Udf, sel *valueSelection) ([]function.ReturnValue, int, error) {
	values, err := udf.ReturnValues()
	if err != nil {
		return nil, 0, err
	}
	if probe, probing := b.impl.(*valueProbeBinder); probing && (sel == nil || !sel.learnOnly) {
		return nil, 0, probe.refuse()
	}
	if sel != nil {
		sel.values = values
	}
	if sel != nil && sel.whole {
		switch {
		case sel.learnOnly:
			return nil, 0, errValuesLearned
		case values == nil:
			return nil, -1, nil
		}
		return values, 0, nil
	}
	if values == nil {
		if sel != nil {
			return nil, 0, moerr.NewInvalidInputf(b.GetContext(), "%s returns one value; .%s picks one of several", name, sel.String())
		}
		return nil, -1, nil
	}
	if sel == nil {
		return nil, 0, moerr.NewInvalidInputf(b.GetContext(), "%s returns %d values; use %s(...).k to pick one or %s(...).* to spread them",
			name, len(values), name, name)
	}
	k, err := function.SelectReturnValue(name, values, sel.index, sel.name)
	if err != nil {
		return nil, 0, err
	}
	return values, k, nil
}

func (sel *valueSelection) String() string {
	if sel.name != "" {
		return sel.name
	}
	return strconv.FormatInt(sel.index, 10)
}

// selectFunctionValue marks the bound call expr as value valueIndex (0-based)
// of the multi-value call that returns returnValues.
func selectFunctionValue(ctx context.Context, expr *plan.Expr, returnValues []function.ReturnValue, valueIndex int) (*plan.Expr, error) {
	call, ok := expr.Expr.(*plan.Expr_F)
	if !ok {
		return nil, moerr.NewInternalErrorf(ctx, "a multi-value function call bound to %T", expr.Expr)
	}
	types := make([]*plan.Type, len(returnValues))
	for i, v := range returnValues {
		typ := v.Type()
		planType := makePlan2Type(&typ)
		types[i] = &planType
	}
	call.F.ReturnTypes = types
	call.F.ValueIndex = int32(valueIndex + 1)
	return expr, nil
}

// selectSQLUdfValue is the query of value k (0-based) of a SQL function
// whose body, statements, is select e1, ..., en: column k+1 of the body as a
// derived table, so the body keeps its meaning (an aggregate, DISTINCT or
// ORDER BY over all n values stays as written); or, for a body that is one
// row of expressions, select e(k+1).
func selectSQLUdfValue(ctx context.Context, name string, statements []tree.Statement, queryBody bool, n, k int) (*tree.Select, error) {
	shapeErr := moerr.NewInvalidInputf(ctx, "%s returns %d values; its body must be select e1, ..., e%d", name, n, n)
	if !queryBody || len(statements) != 1 {
		return nil, shapeErr
	}
	query, ok := statements[0].(*tree.Select)
	if !ok {
		return nil, shapeErr
	}
	clause, ok := query.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != n {
		return nil, shapeErr
	}
	for _, e := range clause.Exprs {
		if _, star := e.Expr.(tree.UnqualifiedStar); star {
			return nil, shapeErr
		}
		if name, ok := e.Expr.(*tree.UnresolvedName); ok && name.Star {
			return nil, shapeErr
		}
	}
	if selectsNoTable(clause) && clause.Where == nil && clause.GroupBy == nil && clause.Having == nil &&
		!clause.Distinct && query.OrderBy == nil && query.Limit == nil && query.With == nil {
		// One row of n expressions: value k is select ek, which binds like
		// the body of a single-value function.
		clause.Exprs = tree.SelectExprs{clause.Exprs[k]}
		return query, nil
	}
	columns := make(tree.IdentifierList, n)
	for i := range columns {
		columns[i] = tree.Identifier("v" + strconv.Itoa(i+1))
	}
	values := &tree.AliasedTableExpr{
		Expr: &tree.ParenTableExpr{Expr: query},
		As:   tree.AliasClause{Alias: "mo_udf_values", Cols: columns},
	}
	return &tree.Select{Select: &tree.SelectClause{
		Exprs: tree.SelectExprs{{Expr: tree.NewUnresolvedColName(string(columns[k]))}},
		From:  &tree.From{Tables: tree.TableExprs{values}},
	}}, nil
}

// sqlUdfValueScalar is the expression of q, a value of a multi-value SQL
// function that selectSQLUdfValue made, when q is select ek with no table
// and ek means the same in any query: no aggregate, window or subquery.
func (builder *QueryBuilder) sqlUdfValueScalar(q *tree.Select) (tree.Expr, bool) {
	clause, ok := q.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 || !selectsNoTable(clause) || clause.Where != nil ||
		clause.GroupBy != nil || clause.Having != nil || clause.Distinct ||
		q.OrderBy != nil || q.Limit != nil || q.With != nil {
		return nil, false
	}
	e := clause.Exprs[0].Expr
	scalar := true
	walkGroupingSetOrderByExpr(e, func(candidate tree.Expr) bool {
		switch x := candidate.(type) {
		case *tree.Subquery:
			scalar = false
		case *tree.FuncExpr:
			name, _ := x.Func.FunctionReference.(*tree.UnresolvedName)
			// A volatile or real-time function stays in a subquery: one
			// that reads no argument is evaluated once per query there.
			if x.WindowSpec != nil || name == nil || builder.isAggregateName(name.ColName()) ||
				function.GetFunctionIsVolatileOrRealTimeRelatedByName(name.ColName()) {
				scalar = false
			}
		}
		return scalar
	})
	return e, scalar
}

// selectsNoTable reports whether clause has no FROM, or FROM DUAL: the parser
// gives a select without FROM an unnamed placeholder table.
func selectsNoTable(clause *tree.SelectClause) bool {
	if clause.From == nil {
		return true
	}
	if len(clause.From.Tables) != 1 {
		return false
	}
	aliased, ok := clause.From.Tables[0].(*tree.AliasedTableExpr)
	if !ok {
		return false
	}
	table, ok := aliased.Expr.(*tree.TableName)
	return ok && isPlaceholderTableName(string(table.SchemaName), string(table.ObjectName))
}
