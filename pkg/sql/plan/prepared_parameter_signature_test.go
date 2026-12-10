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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPreparedSignatureIncludesUnusedExpressions(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want int
	}{
		{"unused exists projection", "select exists(select ? from nation)", 1},
		{"nested and live parameters", "select ?, exists(select (select ?) from nation where n_nationkey = ?), ?", 4},
		{"unused cte", "with c as (select ? as v) select ?", 2},
		{"reused cte", "with c as (select ? as v) select a.v, b.v from c a join c b on true", 1},
		{"conditional expressions", "select if(true, ?, ?)", 2},
		{"quoted marker", "select '?', ? /* ? */", 1},
		{"no marker", "select 1", 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			stmt := tree.NewPrepareString("signature", test.sql)
			defer stmt.Free()
			p, err := buildPrepare(stmt, mock.CurrentContext())
			require.NoError(t, err)
			prepare := p.GetDcl().GetPrepare()
			require.NotNil(t, prepare)
			require.Len(t, prepare.ParamTypes, test.want)
		})
	}
}

func TestPreparedSignatureKeepsOrdinalGaps(t *testing.T) {
	mock := NewMockOptimizer(false)
	stmt := tree.NewPrepareString("signature", "with c as (select ? as v) select ?")
	defer stmt.Free()
	p, err := buildPrepare(stmt, mock.CurrentContext())
	require.NoError(t, err)
	prepare := p.GetDcl().GetPrepare()
	require.Len(t, prepare.ParamTypes, 2)

	filled, err := FillValuesOfParamsInPlan(context.Background(), prepare.Plan, []any{"unused", "selected"})
	require.NoError(t, err)
	query := filled.GetQuery()
	root := query.Nodes[query.Steps[len(query.Steps)-1]]
	require.Equal(t, "selected", root.ProjectList[0].GetLit().GetSval())

	filled, err = FillValuesOfParamsInPlan(context.Background(), prepare.Plan, []any{"different", "again"})
	require.NoError(t, err)
	query = filled.GetQuery()
	root = query.Nodes[query.Steps[len(query.Steps)-1]]
	require.Equal(t, "again", root.ProjectList[0].GetLit().GetSval())
}

func TestInlinePrepareSignaturesArePerStatement(t *testing.T) {
	stmts, err := mysql.Parse(context.Background(), "prepare a from select ?; prepare b from select ?, ?", 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	require.Len(t, stmts, 2)
	first := stmts[0].(*tree.PrepareStmt)
	second := stmts[1].(*tree.PrepareStmt)
	require.Equal(t, &tree.ParameterRange{First: 1, Count: 1}, first.Parameters)
	require.Equal(t, &tree.ParameterRange{First: 2, Count: 2}, second.Parameters)

	mock := NewMockOptimizer(false)
	p, err := buildPrepare(second, mock.CurrentContext())
	require.NoError(t, err)
	require.Len(t, p.GetDcl().GetPrepare().ParamTypes, 2)
}
