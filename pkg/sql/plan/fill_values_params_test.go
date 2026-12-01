// Copyright 2021 - 2026 Matrix Origin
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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

var fillShowVariablesCols = []string{"variable_name", "value"}

// parseShowPredicate parses a supported SHOW VARIABLES statement whose WHERE
// predicate is under test.
func parseShowPredicate(t *testing.T, sql string) *tree.ShowVariables {
	t.Helper()
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	sv, ok := stmt.(*tree.ShowVariables)
	require.True(t, ok)
	require.NotNil(t, sv.Where)
	return sv
}

// bindingType mirrors what preparedExecutionBindingsInto installs for a
// slot: the SQL user variable's source type, the binary protocol's runtime
// type, or the text transport for a plain carried value.
func bindingType(value any) types.Type {
	t := types.T_text.ToType()
	if param, ok := AsParamValue(value); ok {
		if param.HasSourceType && param.SourceType.Oid != 0 &&
			param.SourceType.Oid != types.T_any {
			t = param.SourceType
		} else if param.HasRuntimeType && param.RuntimeType.Oid != 0 {
			t = param.RuntimeType
		}
	}
	return t
}

// bindShowPredicate binds a stored WHERE AST exactly as the frontend SHOW
// evaluator does, through the ordinary predicate binder with this
// execution's prepared source bindings, then applies the execute-time
// constant specialization. It returns the bound predicate before and after
// the specialization.
func bindShowPredicate(t *testing.T, sql string, values []any) (*Expr, *Expr) {
	t.Helper()
	ctx := context.Background()
	sv := parseShowPredicate(t, sql)
	bindings := make([]PreparedSourceBinding, len(values))
	for i := range values {
		bindings[i] = PreparedSourceBinding{Position: int32(i), Type: bindingType(values[i])}
	}
	binderCtx := WithPreparedExecutionBindings(ctx, bindings, values)
	varcharType := types.T_varchar.ToType()
	binder := NewDefaultBinder(binderCtx, nil, nil,
		makePlan2Type(&varcharType), fillShowVariablesCols)
	bound, err := binder.BindExpr(sv.Where.Expr, 0, false)
	require.NoError(t, err)
	filled, err := FillValuesOfParamsInExpr(binderCtx, bound, values)
	require.NoError(t, err)
	return bound, filled
}

// escapeLeaf digs the materialized literal of a folded escape operand: a
// plain literal keeps its place and a consumed cast carries the folded
// literal in its source argument.
func escapeLeaf(e *Expr) *planpb.Literal {
	if e == nil {
		return nil
	}
	if lit := e.GetLit(); lit != nil {
		return lit
	}
	if fn := e.GetF(); fn != nil && len(fn.Args) > 0 {
		return escapeLeaf(fn.Args[0])
	}
	return nil
}

// likeArgs returns the three arguments of the bound like call, whose
// constant-required ESCAPE operand is the third.
func likeArgs(t *testing.T, e *Expr) []*Expr {
	t.Helper()
	fn := e.GetF()
	require.NotNil(t, fn)
	require.True(t, strings.EqualFold(fn.Func.GetObjName(), "like"))
	require.Len(t, fn.Args, 3)
	return fn.Args
}

// escapeOf requires the escape operand to have folded to a literal.
func escapeOf(t *testing.T, e *Expr) *planpb.Literal {
	t.Helper()
	leaf := escapeLeaf(likeArgs(t, e)[2])
	require.NotNil(t, leaf)
	return leaf
}

// firstLikeUnder returns the first like call reachable below e, excluding e.
func firstLikeUnder(e *Expr) *Expr {
	var found *Expr
	var walk func(*Expr)
	walk = func(node *Expr) {
		if found != nil {
			return
		}
		switch impl := node.Expr.(type) {
		case *planpb.Expr_F:
			if impl.F != nil && impl.F.Func != nil &&
				strings.EqualFold(impl.F.Func.GetObjName(), "like") &&
				len(impl.F.Args) == 3 {
				found = node
				return
			}
			for _, arg := range impl.F.Args {
				walk(arg)
			}
		case *planpb.Expr_List:
			if impl.List != nil {
				for _, arg := range impl.List.List {
					walk(arg)
				}
			}
		}
	}
	walk(e)
	return found
}

// containsMarker reports whether a bound marker ParamRef survived anywhere.

func containsMarker(e *Expr) bool {
	if e == nil {
		return false
	}
	switch impl := e.Expr.(type) {
	case *planpb.Expr_P:
		return true
	case *planpb.Expr_F:
		if impl.F == nil {
			return false
		}
		for _, arg := range impl.F.Args {
			if containsMarker(arg) {
				return true
			}
		}
	case *planpb.Expr_List:
		if impl.List == nil {
			return false
		}
		for _, arg := range impl.List.List {
			if containsMarker(arg) {
				return true
			}
		}
	}
	return false
}

// TestFillValuesOfParamsInExprMaterialization exercises the per-slot constant
// materialization behind the SHOW predicate's execute-time fill on a really
// bound "value LIKE pattern ESCAPE ?" predicate: the slot's own source or
// runtime type owns the folded constant's domain, a NULL execution keeps the
// slot's typed null, and plain carried spellings keep their bytes verbatim,
// which is the contract the SQL EXECUTE and COM_STMT carriers rely on.
func TestFillValuesOfParamsInExprMaterialization(t *testing.T) {
	const sql = "show variables where Variable_name like 'max!_allowed!_packet' escape ?"

	carriers := []struct {
		name   string
		value  any
		sval   string
		i64val int64
		isnull bool
	}{
		{"sql text source", ParamValue{Value: "!", HasSourceType: true,
			SourceType: types.T_varchar.ToType()}, "!", 0, false},
		{"sql binary string-domain source", ParamValue{Value: "ab", HasSourceType: true,
			SourceType: types.T_blob.ToType()}, "ab", 0, false},
		{"binary protocol string", ParamValue{Value: "ab", IsBinaryString: true}, "ab", 0, false},
		{"binary protocol runtime type", ParamValue{Value: "-7", HasRuntimeType: true,
			RuntimeType: types.T_int64.ToType()}, "", -7, false},
		{"sql signed source", ParamValue{Value: "-7", HasSourceType: true,
			SourceType: types.T_int64.ToType()}, "", -7, false},
		{"sql signed NULL source", ParamValue{Value: nil, HasSourceType: true,
			SourceType: types.T_int64.ToType()}, "", 0, true},
		{"plain text spelling", "autocommit", "autocommit", 0, false},
		{"plain byte spelling", []byte("ab"), "ab", 0, false},
		{"plain number spelling", int64(7), "7", 0, false},
	}
	for _, c := range carriers {
		t.Run(c.name, func(t *testing.T) {
			_, filled := bindShowPredicate(t, sql, []any{c.value})
			leaf := escapeOf(t, filled)
			require.Equal(t, c.isnull, leaf.GetIsnull())
			if c.isnull {
				return
			}
			if c.sval != "" {
				require.Equal(t, c.sval, leaf.GetSval())
			} else {
				require.Equal(t, c.i64val, leaf.GetI64Val())
			}
		})
	}
}

// TestFillValuesOfParamsInExprLikeEscapeSpecialization exercises the
// specialization walk on really parsed and bound predicates: only the
// constant-required ESCAPE operand of a like/ilike call loses its marker,
// markers nested inside that operand fold with their own slot types through
// the consumed casts, and every other bound marker keeps its typed ParamRef
// execution, so the predicate's non-escape parts return unfilled.
func TestFillValuesOfParamsInExprLikeEscapeSpecialization(t *testing.T) {
	textSource := func(v any) any {
		return ParamValue{Value: v, HasSourceType: true, SourceType: types.T_text.ToType()}
	}
	signedSource := ParamValue{Value: "-1", HasSourceType: true,
		SourceType: types.T_int64.ToType()}

	// The escape marker folds to its constant while the bound value and
	// pattern arguments keep their instance.
	bound, filled := bindShowPredicate(t,
		"show variables where Variable_name like 'max!_allowed!_packet' escape ?",
		[]any{textSource("!")})
	args := likeArgs(t, filled)
	require.Same(t, bound.GetF().Args[0], args[0])
	require.Same(t, bound.GetF().Args[1], args[1])
	require.Equal(t, "!", escapeOf(t, filled).GetSval())

	// A distinct valid rebind changes the confiscated constant only: '/'
	// unescapes nothing on the same stored-predicate semantics.
	_, refilled := bindShowPredicate(t,
		"show variables where Variable_name like 'max!_allowed!_packet' escape ?",
		[]any{textSource("/")})
	require.Equal(t, "/", escapeOf(t, refilled).GetSval())

	// An inner like under the outer pattern argument still specializes its
	// own escape marker on a really bound CONCAT/CASE predicate, while the
	// outer literal escape is untouched.
	nestedBound, nestedFilled := bindShowPredicate(t,
		"show variables where Variable_name like concat('max', case when Variable_name like 'max%' escape ? then '!_allowed!_packet' else 'zz9' end) escape '!'",
		[]any{textSource("!")})
	inner := firstLikeUnder(nestedFilled.GetF().Args[1])
	require.NotNil(t, inner)
	require.NotSame(t, firstLikeUnder(nestedBound.GetF().Args[1]), inner)
	require.Equal(t, "!", escapeOf(t, inner).GetSval())
	require.NotNil(t, escapeLeaf(likeArgs(t, nestedFilled)[2]))

	// Markers inside the escape operand fold with their own slot types
	// through the consumed subtree, on the signed SUBSTRING/ABS predicate.
	_, substring := bindShowPredicate(t,
		"show variables where Variable_name like 'max!_allowed!_packet' escape substring('!/', abs(?), 1)",
		[]any{signedSource})
	require.Equal(t, int64(-1), escapeLeaf(likeArgs(t, substring)[2].GetF().Args[1]).GetI64Val())

	// An IN-list predicate keeps its markers as bound ParamRefs: the walk
	// descends the list without folding anything outside an escape.
	inBound, inFilled := bindShowPredicate(t,
		"show variables where Variable_name in (?, 'autocommit')", []any{textSource("!")})
	require.Same(t, inBound, inFilled)
	// The bound IN predicate passes through the specialization untouched:
	// markers outside an escape operand keep their typed ParamRef execution.

	// A BETWEEN predicate keeps its typed ParamRef execution and returns
	// unfilled.
	rangeBound, rangeFilled := bindShowPredicate(t,
		"show variables where Variable_name between ? and ?",
		[]any{textSource("autocommit"), textSource("autocommit")})
	require.Same(t, rangeBound, rangeFilled)
	require.True(t, containsMarker(rangeFilled))

	// ILIKE owns the same constant-required escape specialization.
	_, ilike := bindShowPredicate(t,
		"show variables where Variable_name ilike 'max!_allowed!_packet' escape ?",
		[]any{textSource("!")})
	ilikeFn := ilike.GetF()
	require.True(t, strings.EqualFold(ilikeFn.Func.GetObjName(), "ilike"))
	require.Len(t, ilikeFn.Args, 3)
	ilikeLeaf := escapeLeaf(ilikeFn.Args[2])
	require.NotNil(t, ilikeLeaf)
	require.Equal(t, "!", ilikeLeaf.GetSval())
}

// TestFillValuesOfParamsInExprRetainedPredicateStructures replays really
// parsed and bound prepared SHOW predicates around the bound structures the
// binder actually retains in the WHERE clause: an all-constant IN list keeps
// its Expr_List both as a predicate conjunct and inside a constant-capable
// ESCAPE expression, and the walk folds only the escape operand's markers
// into this execution's materialized values while retained lists, ordinary
// markers and constant escape operands keep their bound instances.
func TestFillValuesOfParamsInExprRetainedPredicateStructures(t *testing.T) {
	textSource := func(v any) any {
		return ParamValue{Value: v, HasSourceType: true, SourceType: types.T_text.ToType()}
	}

	// A retained all-constant IN list keeps its Expr_List while the sibling
	// like's escape marker folds to this execution's value: the list subtree
	// and its entry instances survive untouched, proving the walk descends
	// the retained list without rebuilding it.
	const inAndEscape = "show variables where Variable_name in ('autocommit','character_set_server') and Variable_name like 'max!_allowed!_packet' escape ?"
	inBound, inFilled := bindShowPredicate(t, inAndEscape, []any{textSource("!")})
	require.NotSame(t, inBound, inFilled)
	andBound := inBound.GetF()
	require.NotNil(t, andBound)
	require.True(t, strings.EqualFold(andBound.Func.GetObjName(), "and"))
	require.Len(t, andBound.Args, 2)
	andFilled := inFilled.GetF()
	require.Len(t, andFilled.Args, 2)
	require.Same(t, andBound.Args[0], andFilled.Args[0])

	inFn := andBound.Args[0].GetF()
	require.NotNil(t, inFn)
	require.True(t, strings.EqualFold(inFn.Func.GetObjName(), "in"))
	boundList := inFn.Args[1].GetList()
	require.NotNil(t, boundList)
	require.Len(t, boundList.List, 2)
	require.Equal(t, "autocommit", escapeLeaf(boundList.List[0]).GetSval())
	filledList := andFilled.Args[0].GetF().Args[1].GetList()
	require.Same(t, boundList, filledList)
	for i, entry := range boundList.List {
		require.Same(t, entry, filledList.List[i])
	}
	require.False(t, containsMarker(andFilled.Args[0]))

	filledLike := firstLikeUnder(inFilled)
	require.NotNil(t, filledLike)
	require.Equal(t, "!", escapeOf(t, filledLike).GetSval())
	require.False(t, containsMarker(filledLike))

	// A distinct valid execution of the same stored predicate folds its own
	// escape value.
	_, inRebound := bindShowPredicate(t, inAndEscape, []any{textSource("/")})
	require.Equal(t, "/", escapeOf(t, firstLikeUnder(inRebound)).GetSval())

	// An IN list inside a constant-capable ESCAPE expression keeps its bound
	// Expr_List too: the membership marker folds to this execution's
	// materialized value, while the retained list instance and the case's
	// constant arms stay as bound, so the escape value is proven from the
	// binding's own structure rather than assumed.
	const caseEscape = "show variables where Variable_name like 'max!_allowed!_packet' escape case when ? in ('!','x') then '!' else '&' end"
	caseBound, caseFilled := bindShowPredicate(t, caseEscape, []any{textSource("x")})
	boundArgs := likeArgs(t, caseBound)
	filledArgs := likeArgs(t, caseFilled)
	require.Same(t, boundArgs[0], filledArgs[0])
	require.Same(t, boundArgs[1], filledArgs[1])
	boundCase := boundArgs[2].GetF()
	require.NotNil(t, boundCase)
	boundIn := boundCase.Args[0].GetF()
	require.NotNil(t, boundIn)
	require.NotNil(t, boundIn.Args[0].GetP())
	filledCase := filledArgs[2].GetF()
	require.True(t, strings.EqualFold(filledCase.Func.GetObjName(), "case"))
	filledIn := filledCase.Args[0].GetF()
	require.True(t, strings.EqualFold(filledIn.Func.GetObjName(), "in"))
	require.Equal(t, "x", filledIn.Args[0].GetLit().GetSval())
	require.Same(t, boundIn.Args[1], filledIn.Args[1])
	require.Len(t, filledIn.Args[1].GetList().List, 2)
	require.False(t, containsMarker(filledArgs[2]))

	// A rebinding outside the member list still proves the folded member
	// value after binding and replay, with the list retained structurally.
	_, caseRebound := bindShowPredicate(t, caseEscape, []any{textSource("w")})
	reboundIn := likeArgs(t, caseRebound)[2].GetF().Args[0].GetF()
	require.Equal(t, "w", reboundIn.Args[0].GetLit().GetSval())
	require.Len(t, reboundIn.Args[1].GetList().List, 2)

	// A constant escape beside an ordinary marker keeps the whole bound
	// predicate handle: the value marker stays its typed ParamRef binding.
	const constEscape = "show variables where Variable_name like ? escape '!'"
	constBound, constFilled := bindShowPredicate(t, constEscape, []any{textSource("max%")})
	require.Same(t, constBound, constFilled)
	require.True(t, containsMarker(constFilled))
	require.Same(t, likeArgs(t, constBound)[2], likeArgs(t, constFilled)[2])

	// A constant-computed escape function operand is left untouched while
	// the ordinary marker elsewhere keeps its typed ParamRef execution.
	const fnEscape = "show variables where Variable_name like 'max!_%' escape substring('!/',2,1) and Value = ?"
	fnBound, fnFilled := bindShowPredicate(t, fnEscape, []any{textSource("on")})
	require.Same(t, fnBound, fnFilled)
	require.True(t, containsMarker(fnFilled))
	fnLike := firstLikeUnder(fnFilled)
	require.NotNil(t, fnLike)
	fnEscapeArg := likeArgs(t, fnLike)[2]
	require.NotNil(t, fnEscapeArg.GetF())
	require.True(t, strings.EqualFold(fnEscapeArg.GetF().Func.GetObjName(), "substring"))

	// An execution without parameter values returns the bound predicate
	// unchanged: an ordinary SHOW statement owns no execute-time bindings,
	// and a nil predicate stays nil.
	zeroFilled, zeroErr := FillValuesOfParamsInExpr(context.Background(), inBound, nil)
	require.NoError(t, zeroErr)
	require.Same(t, inBound, zeroFilled)
	nilExpr, nilErr := FillValuesOfParamsInExpr(context.Background(), nil, nil)
	require.NoError(t, nilErr)
	require.Nil(t, nilExpr)
}
