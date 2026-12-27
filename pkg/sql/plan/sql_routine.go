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
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// The SQL comment keeps the catalog expression executable by older readers.
// Only routines created through this compiler have the call-by-value contract.
// Legacy LANGUAGE SQL AS expressions retain their original binding rules.
const sqlRoutinePrefix = "/*mo_scalar_routine_v1*/ "

// A legacy LANGUAGE SQL AS body may start with the same comment. The
// compiler emits only a typed RETURN or an IF lowered to a CASE. Do not
// classify a legacy catalog row by its leading comment alone.
func splitSQLRoutine(body string) (string, bool) {
	if expr, marked := strings.CutPrefix(body, sqlRoutinePrefix); marked &&
		(strings.HasPrefix(expr, "cast(") || strings.HasPrefix(expr, "case when ")) {
		return expr, true
	}
	return body, false
}

// LegacySQLBody disambiguates newly written legacy expressions even if
// their entire text looks like compiler output. The leading comment is
// inert in both expression and SELECT bodies, including on older readers.
func LegacySQLBody(body string) string {
	if _, routine := splitSQLRoutine(body); routine {
		return "/**/" + body
	}
	return body
}

// Check the bound expression, including calls expanded from legacy UDFs.
// Some volatile overloads are stable for a statement and therefore absent
// from the optimizer's evaluation-count checks. Stay conservative here.
func unsafeRoutineOperand(arg *Expr) bool {
	if evaluationCountMatters(arg) {
		return true
	}
	volatile := false
	_ = visitPlanExprTree(arg, func(e *Expr) error {
		if fn := e.GetF(); fn != nil && function.GetFunctionIsVolatileOrRealTimeRelatedByName(fn.Func.GetObjName()) {
			volatile = true
		}
		return nil
	})
	return volatile
}

// RoutineReplayOptions keeps compiled functions and interpreted procedures
// round-trippable under the SQL mode in which the routine was created.
func RoutineReplayOptions(mode string) []tree.FmtCtxOption {
	opts := []tree.FmtCtxOption{
		tree.WithQuoteIdentifier(), tree.WithSingleQuoteString(),
		tree.WithReplayableComparisonOps(), tree.WithByteExactBinaryLiterals(),
		tree.WithExplicitFloatZeroScale(),
	}
	if mysql.ParseSQLModeFlags(mode).Has(mysql.SQLModeNoBackslashEscapes) {
		opts = append(opts, tree.WithNoBackslashEscape())
	}
	return opts
}

// CompileSQLRoutine lowers a scalar routine to the SQL expression understood
// by the existing UDF catalog and binder. The caller's values never become
// SQL text: $n is bound to a plan expression, including for column arguments.
func CompileSQLRoutine(ctx context.Context, cf *tree.CreateFunction, mode string) (string, error) {
	c := routineCompiler{
		ctx:       ctx,
		opts:      RoutineReplayOptions(mode),
		remaining: 1 << 20,
	}
	scope := make(routineScope, len(cf.Args))
	for i, arg := range cf.Args {
		decl := arg.(*tree.FunctionArgDecl)
		if decl.Name == nil || decl.Name.NumParts != 1 || decl.DefaultVal != nil {
			return "", moerr.NewInvalidInput(ctx, "SQL routine parameters require a name and type")
		}
		if err := c.declare(scope, decl.Name.ColName(), decl.Type, fmt.Sprintf("$%d", i+1), false); err != nil {
			return "", err
		}
	}
	c.ret = c.castType(cf.ReturnType.Type)
	body := []tree.Statement{cf.Routine}
	if block, ok := cf.Routine.(*tree.CompoundStmt); ok {
		body = block.Stmts
	}
	sql, err := c.compile(scope, body, 0)
	if err != nil {
		return "", err
	}
	return sqlRoutinePrefix + sql, nil
}

type routineValue struct {
	typ, sql string
	pending  bool // the last assignment has no guaranteed read on this path yet
}

type routineScope map[string]routineValue

type routineCompiler struct {
	ctx  context.Context
	opts []tree.FmtCtxOption
	ret  string
	// Both repeated references (SET x=x+x) and branching continuations can
	// expand exponentially. Charge all paths to the same creation budget.
	remaining int
}

// CHAR and BINARY have width 1 in a declaration. In a CAST the omitted
// width has a different meaning, so make the declaration width explicit.
func (c *routineCompiler) castType(typ tree.ResolvableTypeReference) string {
	if t, ok := typ.(*tree.T); ok && t.InternalType.DisplayWith == -1 {
		switch strings.ToLower(t.InternalType.FamilyString) {
		case "char", "binary":
			copyType := *t
			copyType.InternalType.DisplayWith = 1
			typ = &copyType
		}
	}
	return tree.StringWithOpts(tree.NewReturnType(typ), dialect.MYSQL, c.opts...)
}

func (c *routineCompiler) declare(scope routineScope, name string, typ tree.ResolvableTypeReference, value string, pending bool) error {
	name = sqlcompat.ToLower(name)
	if _, exists := scope[name]; exists {
		return moerr.NewInvalidInputf(c.ctx, "duplicate routine variable %s", name)
	}
	target, err := getTypeFromAst(c.ctx, typ)
	if err != nil {
		return err
	}
	// An in-range integer initializer (often DEFAULT 0 before SELECT
	// INTO) cannot raise a conversion diagnostic if it is overwritten.
	if width, signed, ok := integerTypeWidth(types.T(target.Id)); pending && ok && !isEnumOrSetPlanType(&target) {
		if signed {
			_, err = strconv.ParseInt(value, 10, width)
		} else {
			_, err = strconv.ParseUint(value, 10, width)
		}
		pending = err != nil
	}
	scope[name] = routineValue{typ: c.castType(typ)}
	return c.assign(scope, name, value, pending)
}

func (c *routineCompiler) assign(scope routineScope, name, sql string, pending bool) error {
	name = sqlcompat.ToLower(name)
	v, found := scope[name]
	if !found {
		return moerr.NewInvalidInputf(c.ctx, "undeclared routine variable %s", name)
	}
	if v.pending {
		return moerr.NewNotSupportedf(c.ctx, "unused assignment to routine variable %s", name)
	}
	v.pending = pending
	v.sql = "cast(" + sql + " as " + v.typ + ")"
	scope[name] = v
	return c.charge(len(v.sql))
}

func (c *routineCompiler) charge(n int) error {
	c.remaining -= n
	if c.remaining < 0 {
		return moerr.NewInvalidInput(c.ctx, "SQL routine expansion limit exceeded")
	}
	return nil
}

// The binder folds these operators to an untyped NULL without evaluating
// the other operand. Cache nested checks to keep long arithmetic chains linear.
func mayBindUntypedNull(expr tree.Expr, cache map[*tree.BinaryExpr]bool) bool {
	expr = unwrapParenExpr(expr)
	if n, ok := expr.(*tree.BinaryExpr); ok {
		switch n.Op {
		case tree.PLUS, tree.MINUS, tree.MULTI, tree.DIV, tree.MOD:
			if result, found := cache[n]; found {
				return result
			}
			cache[n] = mayBindUntypedNull(n.Left, cache) || mayBindUntypedNull(n.Right, cache)
			return cache[n]
		}
	}
	return isNullAstExpr(expr)
}

// Inlining an unused assignment would remove its implicit conversion and
// potentially an entire SELECT. Track reads on each control-flow path. A
// read under short-circuiting syntax, a replaceable UDF, or a query that
// might have no input rows cannot discharge an earlier assignment.
func (scope routineScope) consume(expr tree.Expr) {
	nulls := make(map[*tree.BinaryExpr]bool)
	walkGroupingSetOrderByExpr(expr, func(node tree.Expr) bool {
		switch n := node.(type) {
		case *tree.BinaryExpr:
			return !mayBindUntypedNull(n, nulls)
		case *tree.RangeCond:
			// BETWEEN, IN and row comparisons can lower to AND/OR.
			if _, tuple := unwrapParenExpr(n.Left).(*tree.Tuple); !tuple {
				scope.consume(n.Left)
			}
			return false
		case *tree.ComparisonExpr:
			if _, tuple := unwrapParenExpr(n.Left).(*tree.Tuple); tuple {
				return false
			}
			if n.Op == tree.IN || n.Op == tree.NOT_IN {
				scope.consume(n.Left)
				return false
			}
		case *tree.CaseExpr:
			if n.Expr != nil {
				scope.consume(n.Expr)
			} else if len(n.Whens) > 0 {
				scope.consume(n.Whens[0].Cond)
			}
			return false
		case *tree.AndExpr, *tree.OrExpr, *tree.Subquery:
			return false
		case *tree.FuncExpr:
			name := bareFunctionName(n)
			switch name {
			case "in_range":
				// Reversed bounds fold to false without evaluating the value.
				return false
			case "if", "iff", "ifnull", "coalesce", "nullif":
				if len(n.Exprs) > 0 {
					scope.consume(n.Exprs[0])
				}
				return false
			}
			builtin, _ := function.RoutineBuiltinSafety(name)
			return builtin && !function.GetFunctionIsAggregateByName(name)
		case *tree.UnresolvedName:
			if n.NumParts == 1 && !n.Star {
				key := sqlcompat.ToLower(n.ColName())
				if value := scope[key]; value.pending {
					value.pending = false
					scope[key] = value
				}
			}
		}
		return true
	})
}

// Substitute only name nodes, never text inside a string, a function name or
// a qualified column. A free name outside a SELECT must not capture a column
// from the query that eventually calls the function.
func (c *routineCompiler) expression(scope routineScope, expr tree.Expr, stored bool) (string, error) {
	var err error
	_, query := expr.(*tree.Subquery)
	walkGroupingSetOrderByExpr(expr, func(node tree.Expr) bool {
		switch n := node.(type) {
		case *tree.ParamExpr, *tree.VarExpr:
			err = moerr.NewInvalidInput(c.ctx, "external variables and parameter markers are not allowed in SQL routines")
		case *tree.CastExpr:
			if stored && useExplicitCastOverload(c.ctx, n.Type) {
				err = moerr.NewNotSupported(c.ctx, "diagnostic cast in a stored routine value")
			}
		case *tree.FuncExpr:
			if n.FuncName == nil || n.WindowSpec != nil {
				err = moerr.NewInvalidInput(c.ctx, "expected a scalar routine expression")
				return false
			}
			name := strings.ToLower(n.FuncName.Compare())
			var builtin, safe bool
			if n.Schema == "" && !n.Quoted {
				builtin, safe = function.RoutineBuiltinSafety(name)
			}
			// A local may vanish entirely before binding. Never rely on the
			// current definition of a replaceable function to establish purity.
			if stored && !builtin || builtin && !safe {
				err = moerr.NewNotSupportedf(c.ctx, "volatile or unverified routine expression: %s", name)
			} else if !query && builtin && function.GetFunctionIsAggregateByName(name) {
				err = moerr.NewInvalidInput(c.ctx, "expected a scalar routine expression")
			}
		case *tree.Subquery:
			if n != expr {
				err = moerr.NewNotSupported(c.ctx, "nested subqueries in SQL routines")
			}
		}
		return err == nil
	})
	if err != nil {
		return "", err
	}
	format := tree.WithNameFormatter(func(out *tree.FmtCtx, ref *tree.UnresolvedName) bool {
		if err != nil {
			return true
		}
		if !ref.Star && ref.NumParts == 1 {
			if v, ok := scope[sqlcompat.ToLower(ref.ColName())]; ok {
				if err = c.charge(len(v.sql)); err == nil {
					out.WriteString(v.sql)
				}
				return true
			}
		}
		if !query {
			err = moerr.NewInvalidInputf(c.ctx, "undeclared routine variable %s", tree.String(ref, dialect.MYSQL))
		}
		return false
	})
	sql := tree.StringWithOpts(expr, dialect.MYSQL, append(c.opts, format)...)
	if err != nil {
		return "", err
	}
	scope.consume(expr)
	return sql, c.charge(len(sql))
}

func (c *routineCompiler) compile(scope routineScope, body []tree.Statement, depth int) (string, error) {
	if depth > 64 {
		return "", moerr.NewInvalidInput(c.ctx, "SQL routine nesting limit exceeded")
	}
	for i, stmt := range body {
		if stmt == nil {
			continue
		}
		if err := c.charge(64); err != nil {
			return "", err
		}
		switch s := stmt.(type) {
		case *tree.Declare:
			value, err := c.expression(scope, s.DefaultVal, true)
			if err != nil {
				return "", err
			}
			for _, name := range s.Variables {
				if err := c.declare(scope, name, s.ColumnType, value, !isNullAstExpr(s.DefaultVal)); err != nil {
					return "", err
				}
			}
		case *tree.SetVar:
			for _, a := range s.Assignments {
				if !a.System || a.Global || a.Unqualified || a.SetNames || a.ExplicitScope != "" {
					return "", moerr.NewInvalidInput(c.ctx, "SET requires a local routine variable")
				}
				value, err := c.expression(scope, a.Value, true)
				if err != nil {
					return "", err
				}
				if err := c.assign(scope, a.Name, value, !isNullAstExpr(a.Value)); err != nil {
					return "", err
				}
			}
		case *tree.Select:
			clause, ok := s.Select.(*tree.SelectClause)
			if !ok || len(clause.IntoLocals) != 1 || len(clause.Exprs) != 1 {
				return "", moerr.NewInvalidInput(c.ctx, "SQL functions require a single SELECT INTO target")
			}
			// A scalar subquery returns NULL on an empty result, whereas
			// SELECT INTO must leave its target unchanged. Restrict lowering
			// to projections known to produce exactly one row.
			if !routineSingleRow(s, clause) {
				return "", moerr.NewNotSupported(c.ctx, "SQL function SELECT INTO requires a single-row projection or an ungrouped aggregate")
			}
			sel, source := *s, *clause
			source.IntoLocals = nil
			sel.Select = &source
			value, err := c.expression(scope, tree.NewSubquery(&sel, false), true)
			if err != nil {
				return "", err
			}
			scope.consume(clause.Exprs[0].Expr)
			if err := c.assign(scope, clause.IntoLocals[0], "("+value+")", true); err != nil {
				return "", err
			}
		case *tree.ReturnStmt:
			value, err := c.expression(scope, s.Expr, false)
			if err != nil {
				return "", err
			}
			for name, local := range scope {
				if local.pending {
					return "", moerr.NewNotSupportedf(c.ctx, "unused assignment to routine variable %s", name)
				}
			}
			return "cast(" + value + " as " + c.ret + ")", nil
		case *tree.IfStmt:
			// Append the continuation to each arm. RETURN terminates only
			// its own path, and a SET on one arm cannot affect another.
			rest := body[i+1:]
			var result strings.Builder
			result.WriteString("case")
			arms := []*tree.ElseIfStmt{{Cond: s.Cond, Body: s.Body}}
			for _, arm := range append(arms, s.Elifs...) {
				cond, err := c.expression(scope, arm.Cond, false)
				if err != nil {
					return "", err
				}
				value, err := c.compile(maps.Clone(scope), slices.Concat(arm.Body, rest), depth+1)
				if err != nil {
					return "", err
				}
				fmt.Fprintf(&result, " when %s then %s", cond, value)
			}
			fallback, err := c.compile(scope, slices.Concat(s.Else, rest), depth+1)
			if err != nil {
				return "", err
			}
			fmt.Fprintf(&result, " else %s end", fallback)
			return result.String(), c.charge(result.Len())
		default:
			return "", moerr.NewNotSupportedf(c.ctx, "%s in a scalar SQL function", stmt.GetStatementType())
		}
	}
	return "", moerr.NewInvalidInput(c.ctx, "missing RETURN in SQL function")
}

func routineSingleRow(s *tree.Select, clause *tree.SelectClause) bool {
	if s.Limit != nil || clause.GroupBy != nil || clause.Having != nil {
		return false
	}
	if fn, ok := clause.Exprs[0].Expr.(*tree.FuncExpr); ok && fn.FuncName != nil && fn.Schema == "" && !fn.Quoted &&
		function.GetFunctionIsAggregateByName(fn.FuncName.Compare()) {
		return true
	}
	// The MySQL parser represents an absent FROM with an empty table name.
	if clause.Where != nil || clause.From == nil || len(clause.From.Tables) != 1 {
		return false
	}
	table, ok := clause.From.Tables[0].(*tree.AliasedTableExpr)
	if !ok {
		return false
	}
	name, ok := table.Expr.(*tree.TableName)
	return ok && name.ObjectName == ""
}
