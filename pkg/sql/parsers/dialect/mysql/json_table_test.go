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

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestJSONTableSyntaxAndFormatting(t *testing.T) {
	tests := []struct {
		input  string
		output string
	}{
		{
			input:  `SELECT * FROM JSON_TABLE('[{"a":1}]', '$[*]' COLUMNS(a INT PATH '$.a')) AS jt`,
			output: `select * from json_table('[{"a":1}]', '$[*]' columns(` + "`a`" + ` int path '$.a')) as jt`,
		},
		{
			input: `select * from t, json_table(t.doc, '$[*]' columns(id for ordinality, ` +
				`a varchar(10) character set utf8mb4 path '$.a' default '"x"' on empty error on error, ` +
				`e int exists path '$.e', nested '$.b[*]' columns(b int path '$' null on error), ` +
				`nested path '$.c' columns(c json path '$'))) jt`,
			output: "select * from t cross join json_table(t.doc, '$[*]' columns(`id` for ordinality, " +
				"`a` varchar(10) character set utf8mb4 path '$.a' default '\"x\"' on empty error on error, " +
				"`e` int exists path '$.e', nested path '$.b[*]' columns(`b` int path '$' null on error), " +
				"nested path '$.c' columns(`c` json path '$'))) as jt",
		},
		{
			// ON ERROR before ON EMPTY is accepted and formatted in standard order.
			input:  `select * from json_table(?, '$' columns(a int path '$.a' default '1' on error null on empty)) jt`,
			output: "select * from json_table(?, '$' columns(`a` int path '$.a' null on empty default '1' on error)) as jt",
		},
	}
	for _, test := range tests {
		stmt, err := ParseOne(context.Background(), test.input, 1)
		require.NoError(t, err, test.input)
		formatted := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithSingleQuoteString())
		require.Equal(t, test.output, formatted)
		stmt.Free()

		roundTrip, err := ParseOne(context.Background(), formatted, 1)
		require.NoError(t, err, formatted)
		require.Equal(t, formatted, tree.StringWithOpts(roundTrip, dialect.MYSQL, tree.WithSingleQuoteString()))
		roundTrip.Free()
	}
}

func TestJSONTableColumnTree(t *testing.T) {
	stmt, err := ParseOne(context.Background(), `select * from json_table('[]', '$[*]' columns(`+
		`o for ordinality, a int path '$.a' default '1' on error null on empty, e int exists path '$.e', `+
		`nested path '$.b[*]' columns(b int path '$'))) jt`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	from := stmt.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0]
	tf := from.(*tree.JoinTableExpr).Left.(*tree.AliasedTableExpr).Expr.(*tree.TableFunction)
	require.Equal(t, "json_table", tf.Id())
	require.Len(t, tf.Func.Exprs, 1)
	require.Equal(t, "$[*]", tf.JSONTable.Path)

	columns := tf.JSONTable.Columns
	require.Len(t, columns, 4)
	require.Equal(t, tree.JSONTableColumnOrdinality, columns[0].Kind)
	require.Equal(t, "o", columns[0].Name)

	require.Equal(t, tree.JSONTableColumnPath, columns[1].Kind)
	require.Equal(t, tree.JSONTableResponseNull, columns[1].OnEmpty.Action)
	require.Equal(t, tree.JSONTableResponseDefault, columns[1].OnError.Action)
	require.Equal(t, "1", columns[1].OnError.Default)
	require.True(t, columns[1].ReversePolicies)

	require.Equal(t, tree.JSONTableColumnExists, columns[2].Kind)
	require.Equal(t, "$.e", columns[2].Path)

	require.Equal(t, tree.JSONTableColumnNested, columns[3].Kind)
	require.Equal(t, "$.b[*]", columns[3].Path)
	require.Len(t, columns[3].Children, 1)
	require.Equal(t, "b", columns[3].Children[0].Name)
}

func TestJSONTableKeywordsStayIdentifiers(t *testing.T) {
	for _, sql := range []string{
		"create table path (path int, nested int, ordinality int, empty int, error int)",
		"select path, nested, ordinality, empty, error from path",
		"select empty(a) from t",
		"select a as path from t as nested",
	} {
		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, sql)
		stmt.Free()
	}
	for _, sql := range []string{
		// JSON_TABLE is reserved, as in MySQL.
		"create table json_table (a int)",
		// COLUMNS is required.
		"select * from json_table('[]', '$') jt",
		// PATH is required for a value column.
		"select * from json_table('[]', '$' columns(a int '$')) jt",
	} {
		_, err := ParseOne(context.Background(), sql, 1)
		require.Error(t, err, sql)
	}
}

func TestJSONTablePolicySyntaxWarningCounts(t *testing.T) {
	ctx := context.Background()
	const reversed = "select * from json_table('[]', '$[*]' columns(n int path '$' null on error null on empty)) jt"
	const correct = "select * from json_table('[]', '$[*]' columns(n int path '$' null on empty null on error)) jt"
	parser := &MySQLParser{}
	stmts, err := parser.ParseWithSQLMode(ctx, reversed+";"+correct+";"+reversed, 1, "")
	require.NoError(t, err)
	for _, stmt := range stmts {
		stmt.Free()
	}
	require.Equal(t, map[int]uint64{0: 1, 2: 1}, parser.JSONTablePolicyWarnings())

	stmts, err = parser.ParseWithSQLMode(ctx, correct, 1, "")
	require.NoError(t, err)
	stmts[0].Free()
	require.Empty(t, parser.JSONTablePolicyWarnings())

	stmts, diagnostics, err := ParseWithSQLModeAndDiagnostics(ctx, reversed+" where ?", 1, "")
	require.NoError(t, err)
	stmts[0].Free()
	require.Equal(t, 1, diagnostics.ParamCount)
	require.Equal(t, map[int]uint64{0: 1}, diagnostics.JSONTablePolicyWarnings)
}
