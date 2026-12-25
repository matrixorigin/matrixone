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

package tree

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

type windowStopVisitor struct {
	stopOn  string
	visited []string
}

func (v *windowStopVisitor) Enter(in Expr) (Expr, bool) {
	if col, ok := in.(*UnresolvedName); ok {
		v.visited = append(v.visited, col.ColName())
	}
	return in, false
}

func (v *windowStopVisitor) Exit(in Expr) (Expr, bool) {
	if col, ok := in.(*UnresolvedName); ok && col.ColName() == v.stopOn {
		return in, false
	}
	return in, true
}

func TestFuncExprAcceptVisitsWindowSpec(t *testing.T) {
	makeFunc := func() *FuncExpr {
		return &FuncExpr{
			Func: FuncName2ResolvableFunctionReference(NewUnresolvedColName("sum")),
			Exprs: Exprs{
				NewUnresolvedColName("arg_col"),
			},
			WindowSpec: &WindowSpec{
				RefName: NewCStr("base_w", 1),
				PartitionBy: Exprs{
					nil,
					NewUnresolvedColName("part_col"),
				},
				OrderBy: OrderBy{
					nil,
					NewOrder(NewUnresolvedColName("ord_col"), Ascending, DefaultNullsPosition, false),
				},
				HasFrame: true,
				Frame: &FrameClause{
					Type:   Rows,
					HasEnd: true,
					Start:  &FrameBound{Type: Preceding, Expr: NewUnresolvedColName("start_col")},
					End:    &FrameBound{Type: Following, Expr: NewUnresolvedColName("end_col")},
				},
			},
		}
	}

	v := &windowStopVisitor{}
	_, ok := makeFunc().Accept(v)
	require.True(t, ok)
	require.Equal(t, []string{"arg_col", "part_col", "ord_col", "start_col", "end_col"}, v.visited)

	for _, stop := range []string{"part_col", "ord_col", "start_col"} {
		sv := &windowStopVisitor{stopOn: stop}
		_, ok := makeFunc().Accept(sv)
		require.False(t, ok)
		require.Contains(t, sv.visited, stop)
	}
}

func TestWindowDefinitionsAndSelectClauseFormat(t *testing.T) {
	refOnly := &WindowSpec{RefName: NewCStr("w1", 1), ReferencedOnly: true}
	require.Equal(t, "over w1", String(refOnly, dialect.MYSQL))

	derived := &WindowSpec{
		RefName:     NewCStr("w1", 1),
		PartitionBy: Exprs{NewUnresolvedColName("g")},
		OrderBy:     OrderBy{NewOrder(NewUnresolvedColName("o"), Ascending, DefaultNullsPosition, false)},
		HasFrame:    true,
		Frame: &FrameClause{
			Type:  Rows,
			Start: &FrameBound{Type: Preceding, UnBounded: true},
		},
	}
	require.Equal(t, "over (w1 partition by g order by o asc rows unbounded preceding)", String(derived, dialect.MYSQL))

	clause := &SelectClause{
		Exprs: SelectExprs{{Expr: NewNumVal(int64(1), "1", false, P_int64)}},
		From:  &From{},
		Windows: WindowDefinitions{
			{Name: NewCStr("w1", 1), Spec: &WindowSpec{PartitionBy: Exprs{NewUnresolvedColName("g")}}},
			{Name: NewCStr("w2", 1), Spec: &WindowSpec{RefName: NewCStr("w1", 1)}},
		},
	}
	require.Equal(t, "select 1 window w1 as (partition by g), w2 as (w1)", String(clause, dialect.MYSQL))
}

func TestNamedWindowR2FormatQuotesSpecialAndReservedNames(t *testing.T) {
	// Default formatting preserves unquoted ordinary names while quoting
	// special, reserved, and parenthesized RANGE names.
	require.Equal(t, "over win", String(&WindowSpec{RefName: NewCStr("win", 1), ReferencedOnly: true}, dialect.MYSQL))
	require.Equal(t, "over (win)", String(&WindowSpec{RefName: NewCStr("win", 1)}, dialect.MYSQL))

	require.Equal(t, "over range", String(&WindowSpec{RefName: NewCStr("range", 1), ReferencedOnly: true}, dialect.MYSQL))
	require.Equal(t, "over (`range`)", String(&WindowSpec{RefName: NewCStr("range", 1)}, dialect.MYSQL))
	require.Equal(t, "over (`range` order by o asc)", String(&WindowSpec{
		RefName: NewCStr("range", 1),
		OrderBy: OrderBy{NewOrder(NewUnresolvedColName("o"), Ascending, DefaultNullsPosition, false)},
	}, dialect.MYSQL))

	require.Equal(t, "over `select`", String(&WindowSpec{RefName: NewCStr("select", 1), ReferencedOnly: true}, dialect.MYSQL))
	require.Equal(t, "over (`select`)", String(&WindowSpec{RefName: NewCStr("select", 1)}, dialect.MYSQL))
	require.Equal(t, "`select` as (`rows`)", String(&WindowDefinition{
		Name: NewCStr("select", 1),
		Spec: &WindowSpec{RefName: NewCStr("rows", 1)},
	}, dialect.MYSQL))

	require.Equal(t, "`my win` as (`a``b`)", String(&WindowDefinition{
		Name: NewCStr("my win", 1),
		Spec: &WindowSpec{RefName: NewCStr("a`b", 1)},
	}, dialect.MYSQL))
	require.Equal(t, "over `123`", String(&WindowSpec{RefName: NewCStr("123", 1), ReferencedOnly: true}, dialect.MYSQL))

	// Explicit WithQuoteIdentifier quotes even ordinary names.
	require.Equal(t, "over `win`", StringWithOpts(
		&WindowSpec{RefName: NewCStr("win", 1), ReferencedOnly: true},
		dialect.MYSQL, WithQuoteIdentifier(),
	))
	// WithQuoteSpecialIdentifiers still quotes parenthesized RANGE even when
	// the custom callback considers `range` a bare column identifier.
	require.Equal(t, "over (`range`)", StringWithOpts(
		&WindowSpec{RefName: NewCStr("range", 1)},
		dialect.MYSQL, WithQuoteSpecialIdentifiers(func(string) bool { return false }),
	))
}
