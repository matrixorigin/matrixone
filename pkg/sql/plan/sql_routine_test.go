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
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

type routineCompilerContext struct {
	*MockCompilerContext
	calls int
}

func (ctx *routineCompilerContext) ResolveUdf(name string, args []*Expr) (*function.Udf, error) {
	ctx.calls++
	body := "$1"
	// Bound this fixture independently of the planner's recursion guard.
	if ctx.calls < 8 {
		switch name {
		case "cycle_a":
			body = "cycle_b($1)"
		case "cycle_b":
			body = "cycle_a($1)"
		}
	}
	return &function.Udf{Db: "db", Body: body, Language: "sql"}, nil
}

func TestMySQLRoutineExpansion(t *testing.T) {
	ctx := &routineCompilerContext{MockCompilerContext: NewMockCompilerContext(true)}
	for _, sql := range []string{"select cycle_a(1)", "select safe_fn(safe_fn(1)), safe_fn(2)"} {
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		_, err = NewBaseOptimizer(ctx).Optimize(stmt, false)
		stmt.Free()
		if sql == "select cycle_a(1)" {
			require.ErrorContains(t, err, "recursive SQL function")
			require.Equal(t, 3, ctx.calls)
		} else {
			require.NoError(t, err)
		}
	}
}
