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
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// valueSelection is f(x).k or f(x).name while f(x) binds.
type valueSelection struct {
	call  *tree.FuncExpr
	index int64
	name  string
	taken bool
}

// bindValueOf binds f(x).k: the call, as value k of its N values. Only a
// function that returns several values has values to pick.
func (b *baseBinder) bindValueOf(node *tree.ValueOf, depth int32, isRoot bool) (*plan.Expr, error) {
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
	return expr, nil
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
	if values == nil {
		if sel != nil {
			return nil, 0, moerr.NewInvalidInputf(b.GetContext(), "%s returns one value; .%s picks one of several", name, sel.String())
		}
		return nil, -1, nil
	}
	if sel == nil {
		return nil, 0, moerr.NewInvalidInputf(b.GetContext(), "%s returns %d values; use %s(...).k to pick one", name, len(values), name)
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
