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

func TestMultiValueReturnParse(t *testing.T) {
	ok := []struct{ in, out string }{
		{"create function f(a int) returns (int, varchar(10)) language starlark as 'x' handler 'f'",
			"create function f (a int) returns (int, varchar(10)) language starlark as 'x' handler 'f'"},
		{"create function f(a int) returns (sum double, Cnt bigint) language starlark as 'x' handler 'f'",
			"create function f (a int) returns (sum double, cnt bigint) language starlark as 'x' handler 'f'"},
		// a type keyword as a value name
		{"create function f(a int) returns (date date, text text) language starlark as 'x' handler 'f'",
			"create function f (a int) returns (date date, text text) language starlark as 'x' handler 'f'"},
		{"create function f(a int) returns int language sql as 'select 1'",
			"create function f (a int) returns int language sql as 'select 1'"},
		{"select f(x).1, f(x). 2, f(x).sum, f(x).`Date` from t", "select f(x).1, f(x).2, f(x).sum, f(x).date from t"},
		{"select a from t where f(x).2 > 1 group by f(x).1", "select a from t where f(x).2 > 1 group by f(x).1"},
		// a keyword after ". k" is still a keyword
		{"select f(x). 2 from t", "select f(x).2 from t"},
		{"select f(x). 2 as k from t", "select f(x).2 as k from t"},
		// a name that is not a plain identifier stays quoted, so `1` is not position 1
		{"select f(x).1, f(x).`1`, f(x).`a b`, f(x).`a``b`, f(x).`Select` from t",
			"select f(x).1, f(x).`1`, f(x).`a b`, f(x).`a``b`, f(x).select from t"},
		// f(x).* spreads all values; t.* keeps its meaning
		{"select f(x).*, t.*, g(f(x).*, 1) from t where (f(x).*, 2) = f(y)", "select f(x).*, t.*, g(f(x).*, 1) from t where (f(x).*, 2) = f(y)"},
		{"select f(x). * from t", "select f(x).* from t"},
		// unchanged meanings
		{"select t.a, 1.5, .5 from t", "select t.a, 1.5, .5 from t"},
	}
	for _, c := range ok {
		stmts, err := Parse(context.Background(), c.in, 1)
		require.NoError(t, err, c.in)
		require.Equal(t, c.out, tree.String(stmts[0], 0), c.in)
	}
	bad := []string{
		"select f(x).1e3 from t",
		"select f(x).5.2 from t",
		"select f(x) .5 from t",
		"select f(x).*.1 from t",
		"select f(x).** from t",
		"create function f(a int) returns (int) language starlark as 'x' handler 'f'",
		"create function f(a int) returns (s int, bigint) language starlark as 'x' handler 'f'",
		"create function f(a int) returns (s int, S bigint) language starlark as 'x' handler 'f'",
	}
	for _, in := range bad {
		_, err := Parse(context.Background(), in, 1)
		require.Error(t, err, in)
	}
}
