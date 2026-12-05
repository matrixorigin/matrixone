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
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// flippedComparison is the operator op with its operands swapped.
var flippedComparison = map[string]string{
	"=": "=", "<>": "<>", "!=": "!=", "<=>": "<=>",
	"<": ">", "<=": ">=", ">": "<", ">=": "<=",
}

// rewriteRuneOverlongComparison rewrites r op L, r of a RuneX type that holds
// X code points and L a text literal of more than X code points (after the
// trailing spaces a CHAR ignores), into a comparison with a literal r holds,
// so it stays a native RuneX comparison. With P the first X code points of L,
// and every r at most X code points long:
//
//	r = L    -> r < ''     false, or NULL for a NULL r
//	r <> L   -> r >= ''    true, or NULL for a NULL r
//	r < L    -> r <= P     r < L exactly when r <= P
//	r <= L   -> r <= P     r never equals L
//	r > L    -> r > P
//	r >= L   -> r > P
//	r <=> L  -> false
//
// It returns ok false when the comparison is not of that form; then it binds
// as usual. result is set when the comparison folds to a constant, else the
// rewritten operator and operands are returned.
func rewriteRuneOverlongComparison(name string, args []*Expr) (newName string, newArgs []*Expr, result *Expr, ok bool) {
	if _, isCompare := flippedComparison[name]; !isCompare || len(args) != 2 {
		return "", nil, nil, false
	}
	runeArg, lit := args[0], args[1]
	if !types.T(runeArg.Typ.Id).IsRune() {
		runeArg, lit = lit, runeArg
		name = flippedComparison[name]
	}
	runeType := makeTypeByPlan2Expr(runeArg)
	if !runeType.Oid.IsRune() {
		return "", nil, nil, false
	}
	l := lit.GetLit()
	if l == nil || l.Isnull || l.IsBin || !types.T(lit.Typ.Id).IsMySQLString() {
		return "", nil, nil, false
	}
	sval, isStr := l.Value.(*plan.Literal_Sval)
	if !isStr {
		return "", nil, nil, false
	}
	s := sval.Sval
	if !runeType.IsRuneVarchar() {
		s = strings.TrimRight(s, " ")
	}
	x := runeType.Oid.RuneLen()
	if !utf8.ValidString(s) || utf8.RuneCountInString(s) <= x {
		return "", nil, nil, false
	}
	prefix := s
	for i := range s {
		if x == 0 {
			prefix = s[:i]
			break
		}
		x--
	}
	if strings.IndexByte(prefix, 0) >= 0 {
		return "", nil, nil, false // a NUL, which no RuneX holds
	}
	literal := func(v string) *Expr {
		e := makePlan2StringConstExprWithType(v)
		e.Typ.Charset = lit.Typ.Charset
		e.Typ.CollationVersion = lit.Typ.CollationVersion
		return e
	}
	switch name {
	case "=":
		return "<", []*Expr{runeArg, literal("")}, nil, true
	case "<>", "!=":
		return ">=", []*Expr{runeArg, literal("")}, nil, true
	case "<=>":
		return "", nil, makePlan2BoolConstExprWithType(false), true
	}
	// A CHAR drops trailing spaces of the literal it is compared with, which
	// would change P; such a prefix binds as usual.
	if !runeType.IsRuneVarchar() && strings.HasSuffix(prefix, " ") {
		return "", nil, nil, false
	}
	switch name {
	case "<", "<=":
		return "<=", []*Expr{runeArg, literal(prefix)}, nil, true
	default: // ">", ">="
		return ">", []*Expr{runeArg, literal(prefix)}, nil, true
	}
}
