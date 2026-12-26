// Copyright 2021 Matrix Origin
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

package frontend

import (
	"context"
	"errors"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Only normalize cancellation fallout. A joined execution/cleanup failure
// must retain its own identity even when another child was canceled.
func onlyQueryCancellation(err error) bool {
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		children := e.Unwrap()
		for _, child := range children {
			if !onlyQueryCancellation(child) {
				return false
			}
		}
		return len(children) != 0
	case interface{ Unwrap() error }:
		return onlyQueryCancellation(e.Unwrap())
	default:
		return errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
	}
}

// A standalone SLEEP returns a scalar on KILL QUERY. A table scan, predicate,
// nested call or additional result expression must still abort the request.
func isStandaloneSleep(stmt tree.Statement) bool {
	s, ok := stmt.(*tree.Select)
	if !ok || s.IsPerform || s.With != nil || s.Limit != nil || len(s.OrderBy) != 0 ||
		s.Ep != nil || s.TimeWindow != nil || s.RankOption != nil || s.SelectLockInfo != nil {
		return false
	}
	clause, ok := s.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 || clause.Where != nil || clause.GroupBy != nil ||
		clause.Having != nil || clause.Distinct {
		return false
	}
	// The MySQL parser represents an omitted FROM with an unnamed table.
	if clause.From != nil && len(clause.From.Tables) > 0 {
		table, ok := clause.From.Tables[0].(*tree.AliasedTableExpr)
		if !ok || len(clause.From.Tables) != 1 {
			return false
		}
		name, ok := table.Expr.(*tree.TableName)
		if !ok || name.ObjectName != "" || name.ExplicitSchema {
			return false
		}
	}
	fn, ok := unwrapSleepParens(clause.Exprs[0].Expr).(*tree.FuncExpr)
	if !ok || fn.Schema != "" || fn.Quoted || len(fn.Exprs) != 1 {
		return false
	}
	name, ok := fn.Func.FunctionReference.(*tree.UnresolvedName)
	if !ok || name.NumParts != 1 || !strings.EqualFold(name.ColName(), "sleep") {
		return false
	}
	return isStandaloneSleepDuration(fn.Exprs[0])
}

func isStandaloneSleepDuration(expr tree.Expr) bool {
	switch e := expr.(type) {
	case *tree.NumVal, *tree.ParamExpr:
		return true
	case *tree.VarExpr:
		return e.Name != "" && e.Expr == nil
	case *tree.ParenExpr:
		return isStandaloneSleepDuration(e.Expr)
	case *tree.UnaryExpr:
		return (e.Op == tree.UNARY_PLUS || e.Op == tree.UNARY_MINUS || e.Op == tree.UNARY_TILDE) && isStandaloneSleepDuration(e.Expr)
	case *tree.BinaryExpr:
		switch e.Op {
		case tree.PLUS, tree.MINUS, tree.MULTI, tree.DIV, tree.INTEGER_DIV, tree.MOD,
			tree.BIT_OR, tree.BIT_AND, tree.BIT_XOR, tree.LEFT_SHIFT, tree.RIGHT_SHIFT:
			return isStandaloneSleepDuration(e.Left) && isStandaloneSleepDuration(e.Right)
		}
	case *tree.CastExpr:
		return isStandaloneSleepDuration(e.Expr)
	}
	return false
}

func unwrapSleepParens(expr tree.Expr) tree.Expr {
	for {
		p, ok := expr.(*tree.ParenExpr)
		if !ok {
			return expr
		}
		expr = p.Expr
	}
}

// Eligibility is known before admission. Only the function evaluating SLEEP
// can tell when it is safe to wake it instead of cancelling the request.
func (rt *Routine) armSleep(info *process.SessionInfo) func() {
	info.BeginSleep = rt.beginSleep
	return func() { info.BeginSleep = nil }
}

func (rt *Routine) beginSleep() (<-chan struct{}, func()) {
	wakeup := make(chan struct{}, 1)
	rt.mu.Lock()
	rt.sleepInterrupt = wakeup
	rt.mu.Unlock()
	return wakeup, func() {
		rt.mu.Lock()
		if rt.sleepInterrupt == wakeup {
			rt.sleepInterrupt = nil
		}
		rt.mu.Unlock()
	}
}
