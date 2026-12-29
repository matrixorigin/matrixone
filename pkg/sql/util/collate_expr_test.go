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

package util

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestConvertAccountCollateExpr(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "SELECT account COLLATE utf8mb4_0900_ai_ci FROM t", 1)
	require.NoError(t, err)
	defer stmt.Free()
	expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	require.Contains(t, strings.ToLower(tree.String(expr, dialect.MYSQL)), "collate utf8mb4_0900_ai_ci")

	converted, changed := ConvertAccountToAccountIdWithTableCheck(expr, true, "sys", 0, nil, nil)
	require.False(t, changed)
	require.Equal(t, expr, converted)

	cmpStmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "SELECT (account = 'sys') COLLATE utf8mb4_0900_ai_ci FROM t", 1)
	require.NoError(t, err)
	defer cmpStmt.Free()
	cmpExpr := cmpStmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	converted2, changed2 := ConvertAccountToAccountIdWithTableCheck(cmpExpr, true, "sys", 0, nil, func(name string) (uint32, error) {
		return 0, nil
	})
	require.True(t, changed2)
	formatted := strings.ToLower(tree.String(converted2, dialect.MYSQL))
	require.Contains(t, formatted, "account_id")
	require.Contains(t, formatted, "collate utf8mb4_0900_ai_ci")
}
