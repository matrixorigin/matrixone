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

func TestAggregateDDLParse(t *testing.T) {
	ok := []struct{ in, out string }{
		{"create aggregate my_avg (double) (sfunc = avg_step, stype = (double, bigint), combinefunc = avg_combine, finalfunc = avg_final, initcond = (null, 0))",
			"create aggregate my_avg (double) (sfunc = avg_step, stype = (double, bigint), combinefunc = avg_combine, finalfunc = avg_final, initcond = (null, 0))"},
		// options in any order and letter case; operators and builtins as strings
		{"CREATE OR REPLACE AGGREGATE d.My_Sum (bigint) (COMBINEFUNC = '+', STYPE = bigint, SFUNC = '+')",
			"create or replace aggregate d.my_sum (bigint) (sfunc = '+', stype = bigint, combinefunc = '+')"},
		{"create aggregate m (x double, y int) (sfunc = 'GREATEST', stype = double, initcond = -1.5)",
			"create aggregate m (x double, y int) (sfunc = 'GREATEST', stype = double, initcond = -1.5)"},
		{"create aggregate m (varchar(10)) (sfunc = db1.f, stype = (varchar(10)), initcond = 'it''s')",
			"create aggregate m (varchar(10)) (sfunc = db1.f, stype = (varchar(10)), initcond = ('it''s'))"},
		{"drop aggregate if exists my_avg (double)", "drop aggregate if exists my_avg (double)"},
		{"drop aggregate d.my_avg (double, int)", "drop aggregate d.my_avg (double, int)"},
		// the moving-aggregate options, after the others whatever their order
		{"create aggregate m (bigint) (minvfunc = '-', sfunc = '+', mstype = (bigint, int), msfunc = f, stype = bigint, minitcond = (0, null), mfinalfunc = g)",
			"create aggregate m (bigint) (sfunc = '+', stype = bigint, msfunc = f, minvfunc = '-', mstype = (bigint, int), mfinalfunc = g, minitcond = (0, null))"},
		{"create aggregate m (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '-', mstype = bigint, minitcond = 0)",
			"create aggregate m (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '-', mstype = bigint, minitcond = 0)"},
		// the option names stay identifiers
		{"select sfunc, stype, combinefunc, finalfunc, initcond, aggregate, msfunc, minvfunc, mstype, mfinalfunc, minitcond from aggregate",
			"select sfunc, stype, combinefunc, finalfunc, initcond, aggregate, msfunc, minvfunc, mstype, mfinalfunc, minitcond from aggregate"},
	}
	for _, c := range ok {
		stmts, err := Parse(context.Background(), c.in, 1)
		require.NoError(t, err, c.in)
		require.Equal(t, c.out, tree.String(stmts[0], 0), c.in)
		// The output parses to itself.
		again, err := Parse(context.Background(), c.out, 1)
		require.NoError(t, err, c.out)
		require.Equal(t, c.out, tree.String(again[0], 0), c.out)
	}
	bad := []string{
		"create aggregate a (bigint) (sfunc = f, sfunc = g, stype = bigint)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, stype = int)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, combinefunc = f, combinefunc = g)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, finalfunc = f, finalfunc = g)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, initcond = 1, initcond = 2)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, initcond = f(1))",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, msfunc = f, msfunc = g)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, minvfunc = f, minvfunc = g)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, mstype = int, mstype = int)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, minitcond = 1, minitcond = 2)",
		"create aggregate a (bigint) (bogus = f, stype = bigint)",
		"create aggregate a (bigint)",
	}
	for _, in := range bad {
		_, err := Parse(context.Background(), in, 1)
		require.Error(t, err, in)
	}
	// A string INITCOND keeps its quotes and escapes.
	stmts, err := Parse(context.Background(), `create aggregate a (text) (sfunc = f, stype = text, initcond = 'a\\b''c')`, 1)
	require.NoError(t, err)
	text, null := stmts[0].(*tree.CreateFunction).Aggregate.InitCondText(0)
	require.False(t, null)
	require.Equal(t, `'a\\b''c'`, text)
	again, err := Parse(context.Background(), "select "+text, 1)
	require.NoError(t, err)
	require.Equal(t, `a\b'c`, again[0].(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.NumVal).String())

	// Missing options and a mismatched INITCOND fail validation.
	for _, in := range []string{
		"create aggregate a (bigint) (stype = bigint)",
		"create aggregate a (bigint) (sfunc = f)",
		"create aggregate a (bigint) (sfunc = f, stype = (bigint, int), initcond = 0)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, initcond = ?)",
		// MSFUNC, MINVFUNC and MSTYPE come together
		"create aggregate a (bigint) (sfunc = f, stype = bigint, msfunc = f, mstype = bigint)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, minvfunc = f, mstype = bigint)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, msfunc = f, minvfunc = g)",
		"create aggregate a (bigint) (sfunc = f, stype = bigint, msfunc = f, minvfunc = g, mstype = bigint, minitcond = (1, 2))",
	} {
		stmts, err := Parse(context.Background(), in, 1)
		require.NoError(t, err, in)
		require.Error(t, stmts[0].(*tree.CreateFunction).Valid(), in)
	}
}
