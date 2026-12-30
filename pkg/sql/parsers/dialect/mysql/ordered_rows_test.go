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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestOrderedRowSelectionSyntax(t *testing.T) {
	for _, sql := range []string{
		"select top_n(a, b, c, 2 rows) from t",
		"select bottom_n(*, 11000 rows) from t",
		"select sample(a, 1 rows) from t",
		"select top_n, bottom_n, top_n(a), bottom_n(a, 2) from t",
	} {
		stmt := mustParseStatement(t, context.Background(), sql)
		require.Equal(t, sql, tree.String(stmt, dialect.MYSQL))
		stmt.Free()
	}
	stmt := mustParseStatement(t, context.Background(), "select ToP_N(a, 1 rows) from t")
	require.Equal(t, "select top_n(a, 1 rows) from t", tree.String(stmt, dialect.MYSQL))
	stmt.Free()

	for _, sql := range []string{
		// Without IGNORE_SPACE, a generic call with a star still requires a row count.
		"SELECT COUNT (*) FROM src;",
		"select other(a, 2 rows) from t",
		"select top_n(a, 0 rows) from t",
		"select bottom_n(a, 11001 rows) from t",
		"select top_n(a, 18446744073709551615 rows) from t",
		"select top_n(a, 2 percent) from t",
		"select bottom_n(a, 1 rows, 'row') from t",
		"select top_n(a, 1+1 rows) from t",
	} {
		_, err := ParseOne(context.Background(), sql, 1)
		require.Error(t, err, sql)
	}
}
