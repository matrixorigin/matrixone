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

package mysql

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestNamedWindowR3PredecessorKeywordsAndRoundTrip(t *testing.T) {
	// Direct unquoted legal non-reserved identifiers immediately before WINDOW <name> AS (...).
	directQueries := []string{
		"select row_number() over view window view as ()",
		"select row_number() over modify window modify as ()",
		"select row_number() over returning window returning as ()",
		"select 1 as view window w as ()",
		"select 1 as modify window w as ()",
		"select 1 as returning window w as ()",
		"select 1 from view window w as ()",
		"select 1 from modify window w as ()",
		"select 1 from returning window w as ()",
		"select 1 from t view window w as ()",
		"select 1 from t modify window w as ()",
		"select 1 from t as returning window w as ()",
		"select 1 from t where a = view window w as ()",
		"select 1 from t where a = modify window w as ()",
		"select 1 from t where a = returning window w as ()",
		"select 1 from t group by view window w as ()",
		"select 1 from t group by modify window w as ()",
		"select 1 from t having returning window w as ()",
		"select 1 from t where a = t.view window w as ()",
		"select row_number() over VIEW\n/* comment */\nWINDOW\n/* comment */\nVIEW AS ()",
		"alter view v as select row_number() over modify window modify as ()",
		"alter view v as select row_number() over view window view as ()",
		"alter view v as select row_number() over returning window returning as ()",
		"alter table t add x int as ((select row_number() over modify window modify as ())), modify window int as (1)",
	}

	for _, sql := range directQueries {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err, "sql: %s", sql)
			stmt.Free()
		})
	}

	// Multi-statement state reset between ALTER TABLE MODIFY and SELECT ... OVER modify WINDOW.
	multiSQL := []string{
		"alter table t modify window int as (1); select row_number() over modify window modify as ()",
		"select row_number() over modify window modify as (); alter table t modify window int as (1)",
		"select 1; alter table t change old_col window int as (1); select row_number() over view window view as ()",
	}
	for _, sql := range multiSQL {
		t.Run(sql, func(t *testing.T) {
			stmts, err := Parse(context.Background(), sql, 1)
			require.NoError(t, err, "sql: %s", sql)
			require.GreaterOrEqual(t, len(stmts), 2)
			for _, st := range stmts {
				st.Free()
			}
		})
	}

	// Exhaustive 729-keyword no-FROM round-trip:
	//   SELECT ROW_NUMBER() OVER `<kw>` WINDOW `<kw>` AS ()
	// -> tree.String(...) (which unquotes non-reserved names like view/modify/returning!)
	// -> ParseOne(...) -> tree.String(...)
	quoteIdent := func(name string) string {
		return "`" + strings.ReplaceAll(name, "`", "``") + "`"
	}
	roundTripNoFrom := func(t *testing.T, name string) {
		t.Helper()
		q := quoteIdent(name)
		sql := "select row_number() over " + q + " window " + q + " as ()"
		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, "initial parse failed for %q: %s", name, sql)
		formatted := tree.String(stmt, dialect.MYSQL)
		stmt.Free()

		reparsed, err := ParseOne(context.Background(), formatted, 1)
		require.NoError(t, err, "no-FROM reparse failed for %q: formatted=%q", name, formatted)
		reformatted := tree.String(reparsed, dialect.MYSQL)
		reparsed.Free()
		require.Equal(t, formatted, reformatted, "no-FROM format not idempotent for %q", name)
	}

	candidates := make([]string, 0, len(keywords)+8)
	for kw := range keywords {
		candidates = append(candidates, kw)
	}
	candidates = append(candidates, "window", "range", "view", "modify", "returning", "select", "my win", "a`b")
	for _, name := range candidates {
		roundTripNoFrom(t, name)
	}
}
