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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestNamedWindowR4SiblingExpansionPreservesFirstError(t *testing.T) {
	requireWindowErr := func(t *testing.T, sql string, wantCode uint16, wantSubstr string) {
		t.Helper()
		_, err := buildNamedWindowPlan(t, sql)
		require.Error(t, err, "expected error for: %s", sql)
		moErr, ok := err.(*moerr.Error)
		require.True(t, ok, "expected *moerr.Error, got %T: %v", err, err)
		require.Equal(t, wantCode, moErr.MySQLCode(), "unexpected MySQL code for %s: %v", sql, err)
		require.Equal(t, moerr.MySQLDefaultSqlState, moErr.SqlState(), "unexpected SQLSTATE for %s: %v", sql, err)
		require.ErrorContains(t, err, wantSubstr, "sql: %s", sql)
	}

	t.Run("missing_first_sibling", func(t *testing.T) {
		const sql = "select sum(1) over missing + sum(1) over w from nation window w as ()"
		requireWindowErr(t, sql, moerr.ER_WINDOW_NO_SUCH_WINDOW, "Window name 'missing' is not defined.")

		// Also verify expandNamedWindowReferences returns the first error
		// directly and never mutates the caller's AST WindowSpec to nil.
		stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
		bin := clause.Exprs[0].Expr.(*tree.BinaryExpr)
		leftFn := bin.Left.(*tree.FuncExpr)
		rightFn := bin.Right.(*tree.FuncExpr)

		_, _, expandErr := expandNamedWindowReferences(context.Background(), clause, nil)
		require.Error(t, expandErr)
		moErr, ok := expandErr.(*moerr.Error)
		require.True(t, ok)
		require.Equal(t, moerr.ER_WINDOW_NO_SUCH_WINDOW, moErr.MySQLCode())
		require.ErrorContains(t, expandErr, "Window name 'missing' is not defined.")
		require.NotNil(t, leftFn.WindowSpec)
		require.Equal(t, "missing", leftFn.WindowSpec.RefName.Compare())
		require.NotNil(t, rightFn.WindowSpec)
		require.Equal(t, "w", rightFn.WindowSpec.RefName.Compare())
	})

	t.Run("valid_first_sibling", func(t *testing.T) {
		requireWindowErr(
			t,
			"select sum(1) over w + sum(1) over missing from nation window w as ()",
			moerr.ER_WINDOW_NO_SUCH_WINDOW,
			"Window name 'missing' is not defined.",
		)
	})

	t.Run("valid_pair_control", func(t *testing.T) {
		queryPlan, err := buildNamedWindowPlan(t, "select sum(1) over w + sum(1) over w from nation window w as ()")
		require.NoError(t, err)
		require.NotNil(t, queryPlan.GetQuery())
		require.Len(t, queryPlan.GetQuery().GetHeadings(), 1)
	})

	t.Run("order_by_missing_first_sibling", func(t *testing.T) {
		requireWindowErr(
			t,
			"select n_nationkey from nation window w as () order by sum(1) over missing + sum(1) over w",
			moerr.ER_WINDOW_NO_SUCH_WINDOW,
			"Window name 'missing' is not defined.",
		)
	})

	t.Run("case_missing_first_sibling", func(t *testing.T) {
		requireWindowErr(
			t,
			"select case when sum(1) over missing > 0 then sum(1) over w else 0 end from nation window w as ()",
			moerr.ER_WINDOW_NO_SUCH_WINDOW,
			"Window name 'missing' is not defined.",
		)
	})

	t.Run("coalesce_missing_first_sibling", func(t *testing.T) {
		requireWindowErr(
			t,
			"select coalesce(sum(1) over missing, sum(1) over w) from nation window w as ()",
			moerr.ER_WINDOW_NO_SUCH_WINDOW,
			"Window name 'missing' is not defined.",
		)
	})

	t.Run("two_missing_siblings_preserves_first", func(t *testing.T) {
		requireWindowErr(
			t,
			"select sum(1) over missing_first + sum(1) over missing_second from nation window w as ()",
			moerr.ER_WINDOW_NO_SUCH_WINDOW,
			"Window name 'missing_first' is not defined.",
		)
	})

	t.Run("invalid_inheritance_before_valid_sibling", func(t *testing.T) {
		requireWindowErr(
			t,
			"select sum(1) over (w partition by n_regionkey) + sum(1) over w from nation window w as ()",
			moerr.ER_WINDOW_NO_CHILD_PARTITIONING,
			"cannot define partitioning",
		)
		requireWindowErr(
			t,
			"select sum(1) over (fw) + sum(1) over fw from nation window fw as (order by n_nationkey rows unbounded preceding)",
			moerr.ER_WINDOW_NO_INHERIT_FRAME,
			"has a frame definition",
		)
		requireWindowErr(
			t,
			"select sum(1) over (ow order by n_regionkey) + sum(1) over ow from nation window ow as (order by n_nationkey)",
			moerr.ER_WINDOW_NO_REDEFINE_ORDER_BY,
			"both contain an ORDER BY clause",
		)
	})

	t.Run("nested_missing_inside_valid_window", func(t *testing.T) {
		requireWindowErr(
			t,
			"select sum(sum(1) over missing) over w + sum(1) over w from nation window w as ()",
			moerr.ER_WINDOW_NO_SUCH_WINDOW,
			"Window name 'missing' is not defined.",
		)
	})

	t.Run("subquery_and_view_missing_first_sibling", func(t *testing.T) {
		requireWindowErr(
			t,
			"select (select sum(1) over missing + sum(1) over w from nation window w as () limit 1)",
			moerr.ER_WINDOW_NO_SUCH_WINDOW,
			"Window name 'missing' is not defined.",
		)

		stmt, err := parsers.ParseOne(
			context.Background(),
			dialect.MYSQL,
			"create view v_r4_missing_first as select sum(1) over missing + sum(1) over w from nation window w as ()",
			1,
		)
		require.NoError(t, err)
		defer stmt.Free()
		_, err = BuildPlan(NewMockCompilerContext(false), stmt, false)
		require.Error(t, err)
		moErr, ok := err.(*moerr.Error)
		require.True(t, ok)
		require.Equal(t, moerr.ER_WINDOW_NO_SUCH_WINDOW, moErr.MySQLCode())
		require.ErrorContains(t, err, "Window name 'missing' is not defined.")
	})

	t.Run("circular_and_duplicate_definitions_control", func(t *testing.T) {
		requireWindowErr(
			t,
			"select sum(1) over missing + sum(1) over w1 from nation window w1 as (w2), w2 as (w1)",
			moerr.ER_WINDOW_CIRCULARITY_IN_WINDOW_GRAPH,
			"circularity",
		)
		requireWindowErr(
			t,
			"select sum(1) over missing + sum(1) over w from nation window w as (), w as ()",
			moerr.ER_WINDOW_DUPLICATE_NAME,
			"Window 'w' is defined twice.",
		)
	})

	t.Run("single_expr_window_count_short_circuit", func(t *testing.T) {
		var b strings.Builder
		b.WriteString("select ")
		for i := range maxWindowsPerQueryBlock + 2 {
			if i > 0 {
				b.WriteString(" + ")
			}
			b.WriteString("sum(1) over ()")
		}
		b.WriteString(" from nation")
		requireWindowErr(
			t,
			b.String(),
			moerr.ER_TOO_MANY_WINDOWS,
			"Too many windows in SELECT: 128. Maximum allowed is 127",
		)
	})
}
