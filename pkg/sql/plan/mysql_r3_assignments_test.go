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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func TestMySQLRoutineR3Assignments(t *testing.T) {
	for _, tc := range []struct {
		name, body string
	}{
		{"unused", "declare j json; set j=x; return 7;"},
		{"default", "declare j json default x; return 7;"},
		{"overwritten", "declare j json; set j=x; set j=null; return j;"},
		{"indirect", "declare j json; declare k json; set j=x; set k=j; return 7;"},
		{"query", "declare n int; select count(*) into n from missing_25409; return 7;"},
		{"query_overwritten", "declare n int; select count(*) into n from missing_25409; set n=1; return n;"},
		{"branch", "declare j json; set j=x; if x='1' then return j; end if; return 7;"},
		{"conditional_read", "declare j json; set j=x; return case when x='1' then j else null end;"},
		{"else_if", "declare j json; set j=x; if x='1' then return 1; elseif j is null then return 2; end if; return 3;"},
		{"callee", "declare j json; set j=x; return discard_arg(j);"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create function f(x varchar(32)) returns int begin "+tc.body+" end", 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = CompileSQLRoutine(t.Context(), stmt.(*tree.CreateFunction), "")
			require.ErrorContains(t, err, "unused assignment")
		})
	}
}

// Model a catalog row that predates the creation-time handling of legacy comments.
type routineLegacyCatalog struct{ *MockCompilerContext }

func (ctx *routineLegacyCatalog) ResolveUdf(string, []*Expr) (*function.Udf, error) {
	return &function.Udf{Db: "db", Language: "sql", Body: "/*mo_scalar_routine_v1*/ $1"}, nil
}

func TestMySQLRoutineR3LegacyCatalog(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select legacy_mark(rand())", 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = NewBaseOptimizer(&routineLegacyCatalog{NewMockCompilerContext(true)}).Optimize(stmt, false)
	require.NoError(t, err)
}

func TestMySQLRoutineR3UsedAssignments(t *testing.T) {
	for _, body := range []string{
		"declare n int default 0; select count(*) into n from t; return n;",
		"declare n tinyint unsigned default 255; set n=x; return n;",
		"declare n int default x; return ifnull(n,0);",
		"declare n int default x; return case when n>0 then 1 else 0 end;",
		"declare n int default x; return case n when 0 then 1 else 2 end;",
		"declare n int default x; declare y int; select n into y; return y;",
		"declare n int; if x>0 then set n=x; else set n=-x; end if; return n;",
	} {
		t.Run(body, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create function f(x int) returns int begin "+body+" end", 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = CompileSQLRoutine(t.Context(), stmt.(*tree.CreateFunction), "")
			require.NoError(t, err)
		})
	}
}
