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

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestLike0900ExplicitOperandCollation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sql     string
		want    string
		wantErr string
	}{
		{
			name: "parenthesized column before collate",
			sql:  "select v like ((p) collate utf8mb4_bin)",
			want: "utf8mb4_bin",
		},
		{
			name: "prepared pattern",
			sql:  "select v like ((?) collate UTF8MB4_0900_AS_CS)",
			want: "utf8mb4_0900_as_cs",
		},
		{
			name: "pattern column through parentheses overrides subject",
			sql:  "select v like (((p collate utf8mb4_0900_as_cs)))",
			want: "utf8mb4_0900_as_cs",
		},
		{
			name: "computed pattern",
			sql:  "select v like (concat(p,p) collate utf8mb4_0900_as_cs)",
			want: "utf8mb4_0900_as_cs",
		},
		{
			name: "computed subject",
			sql:  "select ((concat(p,p)) collate utf8mb4_0900_as_cs) like v",
			want: "utf8mb4_0900_as_cs",
		},
		{
			name:    "computed pattern conflicts with explicit subject",
			sql:     "select (v collate utf8mb4_0900_ai_ci) like (concat(p,p) collate utf8mb4_0900_as_cs)",
			wantErr: "Illegal mix of collations",
		},
		{
			name: "pattern literal overrides subject",
			sql:  "select v like ('a' collate utf8mb4_0900_as_cs)",
			want: "utf8mb4_0900_as_cs",
		},
		{
			name: "subject explicit collation",
			sql:  "select (v collate utf8mb4_0900_as_cs) like p",
			want: "utf8mb4_0900_as_cs",
		},
		{
			name: "same explicit collation on both operands",
			sql:  "select (v collate utf8mb4_0900_as_cs) like ('a' collate utf8mb4_0900_as_cs)",
			want: "utf8mb4_0900_as_cs",
		},
		{
			name:    "different explicit collations",
			sql:     "select (v collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
			wantErr: "Illegal mix of collations",
		},
		{
			name: "non0900 explicit collation stays on ordinary path",
			sql:  "select v like ('a' collate utf8mb4_bin)",
			want: "utf8mb4_bin",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			selectStmt := stmt.(*tree.Select).Select.(*tree.SelectClause)
			comparison := selectStmt.Exprs[0].Expr.(*tree.ComparisonExpr)
			binder := &baseBinder{sysCtx: t.Context()}
			got, err := binder.like0900Collation(comparison.Left, comparison.Right, &Expr{})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestComputedLikeCollationAfterQualification(t *testing.T) {
	for _, tc := range []struct {
		sql      string
		conflict bool
	}{
		{"select 'AA' like (concat('a','a') collate utf8mb4_0900_as_cs)", false},
		{"select ('AA' collate utf8mb4_0900_ai_ci) like (concat('a','a') collate utf8mb4_0900_as_cs)", true},
	} {
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
		qualified, err := new(BindContext).qualifyColumnNames(expr, NoAlias)
		require.NoError(t, err)
		cmp := qualified.(*tree.ComparisonExpr)
		binder := &baseBinder{sysCtx: t.Context()}
		got, err := binder.like0900Collation(cmp.Left, cmp.Right, &Expr{})
		if tc.conflict {
			require.ErrorContains(t, err, "Illegal mix of collations")
		} else {
			require.NoError(t, err)
			require.Equal(t, "utf8mb4_0900_as_cs", got)
		}
	}
}
