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
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func jsonSearchNoBackslashEscapes(builder *QueryBuilder, proc *process.Process) bool {
	if builder != nil {
		return builder.noBackslashEscapes
	}
	if proc == nil || proc.Base == nil {
		return false
	}
	mode := proc.GetSessionInfo().SqlMode
	if resolver := proc.GetResolveVariableFunc(); resolver != nil {
		if value, err := resolver("sql_mode", true, false); err == nil {
			if sessionMode, ok := value.(string); ok {
				mode = sessionMode
			}
		}
	}
	if mode == process.EmptySqlModeSentinel {
		mode = ""
	}
	return mysql.HasSQLMode(mode, "NO_BACKSLASH_ESCAPES")
}

// isJSONSearchConstEscapeExpr checks compile-time constancy specifically for
// JSON_SEARCH's 4th escape argument. Unlike shared rule.IsConstant, it allows
// pure-constant CASE expressions (including IFNULL/NULLIF rewrites) while
// strictly verifying every branch contains no columns, parameters, variables,
// subqueries, aggregates, windows, or volatile/real-time functions.
func isJSONSearchConstEscapeExpr(e *plan.Expr) bool {
	switch ef := e.GetExpr().(type) {
	case *plan.Expr_Lit, *plan.Expr_T, *plan.Expr_Vec:
		return true
	case *plan.Expr_F:
		f, exists := function.GetFunctionByIdWithoutError(ef.F.GetFunc().GetObj())
		if !exists || f.CannotFold() || f.IsAgg() || f.IsWin() || f.IsRealTimeRelated() ||
			function.MayWarnOnIntegerCast(ef.F) {
			return false
		}
		for _, arg := range ef.F.Args {
			if !isJSONSearchConstEscapeExpr(arg) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		for _, arg := range ef.List.GetList() {
			if !isJSONSearchConstEscapeExpr(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// evalJSONSearchBoolTriState evaluates an already-pruned compile-time constant
// condition expression directly via colexec without materializing intermediate
// values through GetConstantValue.
func evalJSONSearchBoolTriState(ctx context.Context, proc *process.Process, condExpr *plan.Expr) (val bool, isNull bool, err error) {
	if lit := condExpr.GetLit(); lit != nil {
		if lit.Isnull {
			return false, true, nil
		}
		if bval, ok := lit.Value.(*plan.Literal_Bval); ok {
			return bval.Bval, false, nil
		}
	}
	evalExpr := condExpr
	if types.T(condExpr.Typ.Id) != types.T_bool {
		// Delegate non-boolean condition truthiness (e.g. IF(1, ...)) to MatrixOne's
		// own IF operator on constant booleans without touching either branch.
		evalExpr, err = BindFuncExprImplByPlanExpr(ctx, "if", []*plan.Expr{
			DeepCopyExpr(condExpr),
			makePlan2BoolConstExprWithType(true),
			makePlan2BoolConstExprWithType(false),
		})
		if err != nil {
			return false, false, err
		}
	}
	vec, free, _, err := rule.EvaluateConstantExpression(proc, evalExpr, batch.EmptyForConstFoldBatch)
	if err != nil {
		return false, false, err
	}
	defer free()
	if vec.IsNull(0) {
		return false, true, nil
	}
	return vector.MustFixedColNoTypeCheck[bool](vec)[0], false, nil
}

// pruneJSONSearchConstEscape selectively prunes conditional short-circuiting
// nodes (CASE/IFNULL/NULLIF, IF, COALESCE, AND, OR) so untaken branches are
// never evaluated, while leaving non-conditional subtrees (including T_json
// intermediates such as JSON_UNQUOTE(JSON_EXTRACT(...))) intact for a single
// final evaluation.
func pruneJSONSearchConstEscape(ctx context.Context, proc *process.Process, expr *plan.Expr) (*plan.Expr, error) {
	switch ef := expr.GetExpr().(type) {
	case *plan.Expr_Lit, *plan.Expr_T, *plan.Expr_Vec:
		return expr, nil
	case *plan.Expr_List:
		items := make([]*plan.Expr, len(ef.List.GetList()))
		for i, item := range ef.List.GetList() {
			pruned, err := pruneJSONSearchConstEscape(ctx, proc, item)
			if err != nil {
				return nil, err
			}
			items[i] = pruned
		}
		listCopy := &plan.Expr{
			Typ:  expr.Typ,
			Expr: &plan.Expr_List{List: &plan.ExprList{List: items}},
		}
		return ConstantFold(batch.EmptyForConstFoldBatch, listCopy, proc, false, true)
	case *plan.Expr_F:
		fid, _ := function.DecodeOverloadID(ef.F.Func.GetObj())
		switch fid {
		case function.CASE:
			args := ef.F.Args
			for i := 0; i+1 < len(args); i += 2 {
				condPruned, err := pruneJSONSearchConstEscape(ctx, proc, args[i])
				if err != nil {
					return nil, err
				}
				ok, isNull, err := evalJSONSearchBoolTriState(ctx, proc, condPruned)
				if err != nil {
					return nil, err
				}
				if !isNull && ok {
					return pruneJSONSearchConstEscape(ctx, proc, args[i+1])
				}
			}
			if len(args)%2 == 1 {
				return pruneJSONSearchConstEscape(ctx, proc, args[len(args)-1])
			}
			return &plan.Expr{
				Typ:  expr.Typ,
				Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
			}, nil

		case function.IFF:
			if len(ef.F.Args) == 3 {
				condPruned, err := pruneJSONSearchConstEscape(ctx, proc, ef.F.Args[0])
				if err != nil {
					return nil, err
				}
				ok, isNull, err := evalJSONSearchBoolTriState(ctx, proc, condPruned)
				if err != nil {
					return nil, err
				}
				if !isNull && ok {
					return pruneJSONSearchConstEscape(ctx, proc, ef.F.Args[1])
				}
				return pruneJSONSearchConstEscape(ctx, proc, ef.F.Args[2])
			}

		case function.COALESCE:
			for _, arg := range ef.F.Args {
				argPruned, err := pruneJSONSearchConstEscape(ctx, proc, arg)
				if err != nil {
					return nil, err
				}
				if lit := argPruned.GetLit(); lit != nil {
					if !lit.Isnull {
						return argPruned, nil
					}
					continue
				}
				vec, free, _, err := rule.EvaluateConstantExpression(proc, argPruned, batch.EmptyForConstFoldBatch)
				if err != nil {
					return nil, err
				}
				isNull := vec.IsNull(0)
				free()
				if !isNull {
					return argPruned, nil
				}
			}
			return &plan.Expr{
				Typ:  expr.Typ,
				Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
			}, nil

		case function.AND, function.OR:
			if len(ef.F.Args) == 2 {
				leftPruned, err := pruneJSONSearchConstEscape(ctx, proc, ef.F.Args[0])
				if err != nil {
					return nil, err
				}
				val, isNull, err := evalJSONSearchBoolTriState(ctx, proc, leftPruned)
				if err != nil {
					return nil, err
				}
				if !isNull && fid == function.AND && !val {
					return makePlan2BoolConstExprWithType(false), nil
				}
				if !isNull && fid == function.OR && val {
					return makePlan2BoolConstExprWithType(true), nil
				}
				rightPruned, err := pruneJSONSearchConstEscape(ctx, proc, ef.F.Args[1])
				if err != nil {
					return nil, err
				}
				var leftExpr *plan.Expr
				if isNull {
					leftExpr = &plan.Expr{
						Typ:  leftPruned.Typ,
						Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
					}
				} else {
					leftExpr = makePlan2BoolConstExprWithType(val)
				}
				return &plan.Expr{
					Typ: expr.Typ,
					Expr: &plan.Expr_F{
						F: &plan.Function{
							Func: ef.F.Func,
							Args: []*plan.Expr{leftExpr, rightPruned},
						},
					},
				}, nil
			}
		}

		prunedArgs := make([]*plan.Expr, len(ef.F.Args))
		for i, arg := range ef.F.Args {
			pruned, err := pruneJSONSearchConstEscape(ctx, proc, arg)
			if err != nil {
				return nil, err
			}
			prunedArgs[i] = pruned
		}
		return &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: ef.F.Func,
					Args: prunedArgs,
				},
			},
		}, nil
	default:
		return nil, moerr.NewWrongArguments(ctx, "ESCAPE")
	}
}

// resolveJSONSearchEscapeArgs resolves JSON_SEARCH's optional 4th escape
// argument during binding/reprepare under the active SQL mode:
//   - omitted in normal mode -> "\\"
//   - omitted in NO_BACKSLASH_ESCAPES -> "" (escape disabled)
//   - explicit SQL NULL in either mode -> "\\"
//   - explicit "" in normal mode -> "" (escape disabled)
//   - explicit "" in NO_BACKSLASH_ESCAPES -> ER_WRONG_ARGUMENTS (1210)
//   - explicit 1-rune constant -> that rune
//   - multi-rune, invalid UTF-8, or non-constant (column/subquery/ParamRef/var) -> ER_WRONG_ARGUMENTS (1210)
func resolveJSONSearchEscapeArgs(
	ctx context.Context,
	proc *process.Process,
	builder *QueryBuilder,
	args []*plan.Expr,
) ([]*plan.Expr, error) {
	noBackslashEscapes := jsonSearchNoBackslashEscapes(builder, proc)

	if len(args) == 3 {
		if noBackslashEscapes {
			return append(args, makePlan2StringConstExprWithType("")), nil
		}
		return append(args, makePlan2StringConstExprWithType("\\")), nil
	}

	escExpr := args[3]
	if !isJSONSearchConstEscapeExpr(escExpr) {
		return nil, moerr.NewWrongArguments(ctx, "ESCAPE")
	}

	var escStr string
	var isNull bool
	if lit := escExpr.GetLit(); lit != nil {
		if lit.Isnull {
			isNull = true
		} else {
			sval, ok := lit.Value.(*plan.Literal_Sval)
			if !ok {
				return nil, moerr.NewWrongArguments(ctx, "ESCAPE")
			}
			escStr = sval.Sval
		}
	} else {
		if defines.IsAuthorizationViewBinding(ctx) {
			return args, nil
		}
		if proc == nil {
			return nil, moerr.NewWrongArguments(ctx, "ESCAPE")
		}
		pruned, err := pruneJSONSearchConstEscape(ctx, proc, escExpr)
		if err != nil {
			return nil, err
		}
		if lit := pruned.GetLit(); lit != nil {
			if lit.Isnull {
				isNull = true
			} else {
				sval, ok := lit.Value.(*plan.Literal_Sval)
				if !ok {
					return nil, moerr.NewWrongArguments(ctx, "ESCAPE")
				}
				escStr = sval.Sval
			}
		} else {
			// Evaluate the single pruned escape expression directly. Hard
			// errors propagate; warning-only NULL results (e.g. STR_TO_DATE
			// parse failure) match MySQL 8.0 and fall back to default '\\'.
			vec, free, _, err := rule.EvaluateConstantExpression(proc, pruned, batch.EmptyForConstFoldBatch)
			if err != nil {
				return nil, err
			}
			defer free()
			if vec.IsNull(0) {
				isNull = true
			} else if vec.GetType().Oid.IsMySQLString() {
				escStr = vec.GetStringAt(0)
			} else {
				return nil, moerr.NewWrongArguments(ctx, "ESCAPE")
			}
		}
	}

	if isNull {
		args[3] = makePlan2StringConstExprWithType("\\")
		return args, nil
	}
	if !utf8.ValidString(escStr) || utf8.RuneCountInString(escStr) > 1 {
		return nil, moerr.NewWrongArguments(ctx, "ESCAPE")
	}
	if len(escStr) == 0 && noBackslashEscapes {
		return nil, moerr.NewWrongArguments(ctx, "ESCAPE")
	}
	args[3] = makePlan2StringConstExprWithType(escStr)
	return args, nil
}
