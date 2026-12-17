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

package mysql

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestTableCallbackDDLParse(t *testing.T) {
	ok := []struct{ in, out string }{
		{"create function my_series (lo bigint, hi bigint) returns table (n bigint) (nextfunc = series_next)",
			"create function my_series (lo bigint, hi bigint) returns table (n bigint) (nextfunc = series_next)"},
		// options in any order and letter case; a builtin as a string
		{"CREATE OR REPLACE FUNCTION d.Words (s varchar(100)) RETURNS TABLE (Word varchar(100), pos int) (NEXTFUNC = d.tok_next, STYPE = (varchar(100), int), INITFUNC = tok_init)",
			"create or replace function d.words (s varchar(100)) returns table (Word varchar(100), pos int) (stype = (varchar(100), int), initfunc = tok_init, nextfunc = d.tok_next)"},
		{"create function f (x int) returns table (y int) (stype = bigint, initfunc = 'ABS', nextfunc = g)",
			"create function f (x int) returns table (y int) (stype = bigint, initfunc = 'ABS', nextfunc = g)"},
		// the option names stay identifiers
		{"select initfunc, nextfunc from nextfunc", "select initfunc, nextfunc from nextfunc"},
	}
	for _, c := range ok {
		stmts, err := Parse(context.Background(), c.in, 1)
		require.NoError(t, err, c.in)
		require.Equal(t, c.out, tree.String(stmts[0], 0), c.in)
		again, err := Parse(context.Background(), c.out, 1)
		require.NoError(t, err, c.out)
		require.Equal(t, c.out, tree.String(again[0], 0), c.out)
		if cf, ok := stmts[0].(*tree.CreateFunction); ok {
			require.NoError(t, cf.Valid(), c.in)
		}
	}
	bad := []string{
		"create function f (x int) returns table (y int) (nextfunc = g, nextfunc = h)",
		"create function f (x int) returns table (y int) (initfunc = g, initfunc = h, nextfunc = n)",
		"create function f (x int) returns table (y int) (stype = int, stype = int, nextfunc = n)",
		"create function f (x int) returns table (y int) (sfunc = g)",
		"create function f (x int) returns table (y int) ()",
		// options need RETURNS TABLE
		"create function f (x int) returns int (nextfunc = g)",
		"create function f (x int) returns table (y int) (nextfunc = g) language sql as 'select 1'",
	}
	for _, in := range bad {
		_, err := Parse(context.Background(), in, 1)
		require.Error(t, err, in)
	}
	invalid := []string{
		// NEXTFUNC is required
		"create function f (x int) returns table (y int) (initfunc = g)",
		"create function f (x int) returns table (y int, Y int) (nextfunc = g)",
	}
	for _, in := range invalid {
		stmts, err := Parse(context.Background(), in, 1)
		require.NoError(t, err, in)
		require.Error(t, stmts[0].(*tree.CreateFunction).Valid(), in)
	}
}
