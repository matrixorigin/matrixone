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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestDefaultValFormatWithMySQLDialect(t *testing.T) {
	for _, tc := range []struct {
		col  string
		want string
	}{
		{col: "a", want: "default(`a`)"},
		{col: "id", want: "default(`id`)"},
		{col: "$a", want: "default(`$a`)"},
		{col: "$a$", want: "default(`$a$`)"},
		{col: "$$", want: "default(`$$`)"},
		{col: "count", want: "default(`count`)"},
		{col: "select", want: "default(`select`)"},
		{col: "minus", want: "default(`minus`)"},
		{col: "ilike", want: "default(`ilike`)"},
		{col: "with space", want: "default(`with space`)"},
		{col: "a`b", want: "default(`a``b`)"},
	} {
		t.Run(tc.col, func(t *testing.T) {
			fmtCtx := tree.NewFmtCtx(dialect.MYSQL)
			tree.NewDefaultFunc(tree.NewUnresolvedColName(tc.col)).Format(fmtCtx)
			require.Equal(t, tc.want, fmtCtx.String())

			stmt, err := ParseOne(t.Context(), "select "+fmtCtx.String(), 1)
			require.NoError(t, err)
			defer stmt.Free()
			expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			require.IsType(t, &tree.DefaultFunc{}, expr)
			require.Equal(t, tc.col, expr.(*tree.DefaultFunc).Col.ColName())
		})
	}
}

func TestDefaultFuncInDoAssignment(t *testing.T) {
	const sql = "do @saved := (select default(`with space`) from t where id = ?)"
	stmt, err := ParseOne(t.Context(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()

	do := stmt.(*tree.Do)
	require.True(t, do.HasParameterMarkers)
	require.Len(t, do.Exprs, 1)
	require.Equal(t, "saved", do.Exprs[0].Target.Name)
	sub := do.Exprs[0].Expr.(*tree.Subquery).Select.(*tree.ParenSelect)
	expr := sub.Select.Select.(*tree.SelectClause).Exprs[0].Expr
	require.Equal(t, "with space", expr.(*tree.DefaultFunc).Col.ColName())
	require.Equal(t, sql, tree.String(do, dialect.MYSQL))
}
