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

package mysql

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// ON EMPTY must not reserve the existing EMPTY function or column name.
func TestJSONTableEmptyKeywordPreservesFunctionCalls(t *testing.T) {
	for _, sql := range []string{
		"SELECT EMPTY(''), empty(NULL), EmPtY('value')",
		"SELECT empty /* keyword-function control */ ('')",
		"INSERT INTO char_test(str2) VALUES(EMPTY(CONCAT_WS(' ', 'ABCDE', 'JKFL')))",
		"CREATE TABLE string04 AS SELECT oct(col2), empty(col3), length(col1) FROM string01",
		"SELECT empty FROM t",
		"SELECT * FROM JSON_TABLE('[1]', '$[*]' COLUMNS(v INT PATH '$' NULL ON EMPTY ERROR ON ERROR)) jt",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), sql, 1)
			if err != nil {
				t.Fatalf("EMPTY keyword compatibility rejected: %v", err)
			}
			stmt.Free()
		})
	}
}

// These forms must reach the planner before consumer regressions can run.
func TestJSONTableConsumerSyntax(t *testing.T) {
	for _, tc := range []struct{ name, sql string }{
		{"constant_text", `SELECT jt.n FROM JSON_TABLE('[1,2]', '$[*]' COLUMNS(n INT PATH '$')) AS jt ORDER BY jt.n`},
		{"varchar", `SELECT jt.channel FROM JSON_TABLE('["alpha","beta"]', '$[*]' COLUMNS(channel VARCHAR(150) PATH '$')) AS jt ORDER BY jt.channel`},
		{"varchar_charset", `SELECT jt.channel FROM JSON_TABLE('["alpha","beta"]', '$[*]' COLUMNS(channel VARCHAR(150) CHARACTER SET utf8mb4 PATH '$')) AS jt ORDER BY jt.channel`},
		{"correlated_text", `SELECT t.id, jt.n FROM jt_input AS t, JSON_TABLE(t.doc, '$[*]' COLUMNS(n INT PATH '$')) AS jt ORDER BY t.id, jt.n`},
		{"stage_datalink", `SELECT jt.n FROM JSON_TABLE(CAST('stage://jt_stage/input.json' AS DATALINK), '$[*]' COLUMNS(n INT PATH '$')) AS jt ORDER BY jt.n`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), tc.sql, 1)
			if err != nil {
				t.Fatalf("required JSON_TABLE SQL consumer rejected by parser: %v", err)
			}
			stmt.Free()
		})
	}
}

func TestJSONTableColumnCharset(t *testing.T) {
	for _, tc := range []struct {
		name, column, charset string
		specified             bool
	}{
		{"omitted", `v varchar(20) PATH '$'`, "", false},
		{"varchar", `v varchar(150) CHARACTER SET utf8mb4 PATH '$'`, "utf8mb4", true},
		{"char", `v char(4) CHAR SET UTF8MB4 PATH '$'`, "utf8mb4", true},
		{"text", `v text CHARSET 'utf8mb4' PATH '$'`, "utf8mb4", true},
		{"nested", `NESTED PATH '$[*]' COLUMNS(v varchar(20) CHARACTER SET utf8mb4 PATH '$')`, "utf8mb4", true},
		{"exists", `v varchar(20) CHARACTER SET utf8mb4 EXISTS PATH '$'`, "utf8mb4", true},
		{"multiple", `v varchar(20) CHARACTER SET utf8mb4 PATH '$', w varchar(20) CHARACTER SET utf8 PATH '$'`, "utf8mb4", true},
		{"empty_name", `v varchar(20) CHARACTER SET '' PATH '$'`, "", true},
		{"escaped_name", `v varchar(20) CHARACTER SET 'not''a_charset' PATH '$'`, "not'a_charset", true},
	} {
		for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES,ANSI_QUOTES"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				stmt, err := ParseOneWithSQLMode(context.Background(),
					`SELECT * FROM JSON_TABLE('[]', '$[*]' COLUMNS(`+tc.column+`)) jt`, 1, mode)
				require.NoError(t, err)
				defer stmt.Free()
				original := jsonTableSpec(t, stmt)
				column := original.Columns[0]
				if column.Kind == "nested" {
					column = column.Children[0]
				}
				if tc.specified {
					require.NotNil(t, column.Charset)
					require.Equal(t, tc.charset, *column.Charset)
				} else {
					require.Nil(t, column.Charset)
				}
				var opts []tree.FmtCtxOption
				if mode != "" {
					opts = append(opts, tree.WithNoBackslashEscape())
				}
				formatted := tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
				roundTrip, err := ParseOneWithSQLMode(context.Background(), formatted, 1, mode)
				require.NoError(t, err, formatted)
				defer roundTrip.Free()
				require.Equal(t, original, jsonTableSpec(t, roundTrip))
				require.Equal(t, formatted, tree.StringWithOpts(roundTrip, dialect.MYSQL, opts...))
			})
		}
	}
}

func jsonTableSpec(t *testing.T, stmt tree.Statement) *tree.JSONTable {
	t.Helper()
	table := stmt.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0]
	for {
		switch node := table.(type) {
		case *tree.JoinTableExpr:
			table = node.Left
		case *tree.AliasedTableExpr:
			table = node.Expr
		case *tree.TableFunction:
			return node.JSONTable
		default:
			t.Fatalf("unexpected FROM shape %T", node)
			return nil
		}
	}
}

func TestJSONTableFormatRoundTripSQLModes(t *testing.T) {
	for _, tc := range []struct{ mode, sql string }{
		{"", `SELECT * FROM JSON_TABLE('{}', '$."a\\\\b''c"' COLUMNS(v VARCHAR(20) PATH '$."a\\\\b''c"' DEFAULT '"a\\\\b''c"' ON EMPTY)) jt`},
		{"NO_BACKSLASH_ESCAPES,ANSI_QUOTES", `SELECT * FROM JSON_TABLE('{}', '$."a\\b''c"' COLUMNS(v VARCHAR(20) PATH '$."a\\b''c"' DEFAULT '"a\\b''c"' ON EMPTY)) jt`},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			stmt, err := ParseOneWithSQLMode(context.Background(), tc.sql, 1, tc.mode)
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Free()
			original := jsonTableSpec(t, stmt)
			if original.Path != `$."a\\b'c"` || original.Columns[0].OnEmpty.Default != `"a\\b'c"` {
				t.Fatalf("literal bytes differ from independent oracle: %#v", original)
			}
			for _, independent := range []bool{false, true} {
				var opts []tree.FmtCtxOption
				if strings.Contains(tc.mode, "NO_BACKSLASH_ESCAPES") {
					opts = append(opts, tree.WithNoBackslashEscape())
				}
				if independent {
					opts = append(opts, tree.WithModeIndependentStringLiterals())
				}
				formatted := tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
				roundTrip, err := ParseOneWithSQLMode(context.Background(), formatted, 1, tc.mode)
				if err != nil {
					t.Fatalf("reparse %q: %v", formatted, err)
				}
				reparsed := jsonTableSpec(t, roundTrip)
				before, after := original.Columns[0], reparsed.Columns[0]
				if original.Path != reparsed.Path || before.Path != after.Path || before.Name != after.Name ||
					before.Kind != after.Kind || before.OnEmpty.Action != after.OnEmpty.Action ||
					before.OnEmpty.Default != after.OnEmpty.Default ||
					before.Type.InternalType.Oid != after.Type.InternalType.Oid ||
					before.Type.InternalType.Width != after.Type.InternalType.Width {
					roundTrip.Free()
					t.Fatalf("path/default/type bytes changed after format: %q", formatted)
				}
				if again := tree.StringWithOpts(roundTrip, dialect.MYSQL, opts...); again != formatted {
					roundTrip.Free()
					t.Fatalf("non-idempotent format: %q != %q", again, formatted)
				}
				roundTrip.Free()
			}
		})
	}
}

func TestJSONTableFormatQuotedColumnNames(t *testing.T) {
	const sql = "SELECT * FROM JSON_TABLE('[1]', '$[*]' COLUMNS(`a-b` INT PATH '$', " +
		"`row``num` FOR ORDINALITY, NESTED PATH '$' COLUMNS(`select` INT EXISTS PATH '$'))) jt"
	stmt, err := ParseOneWithSQLMode(t.Context(), sql, 1, "")
	require.NoError(t, err)
	defer stmt.Free()

	for _, opts := range [][]tree.FmtCtxOption{
		{tree.WithViewDefinition()},
		{tree.WithQuoteIdentifier(), tree.WithModeIndependentStringLiterals()},
	} {
		formatted := tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
		reparsed, err := ParseOneWithSQLMode(t.Context(), formatted, 1, "")
		require.NoError(t, err, "reparse %q", formatted)
		columns := jsonTableSpec(t, reparsed).Columns
		require.Equal(t, "a-b", columns[0].Name)
		require.Equal(t, "row`num", columns[1].Name)
		require.Equal(t, "select", columns[2].Children[0].Name)
		reparsed.Free()
	}
}

func TestJSONTableViewDefinitionAcrossSQLModes(t *testing.T) {
	const noBackslashEscapes = "NO_BACKSLASH_ESCAPES,ANSI_QUOTES"
	const sql = `SELECT * FROM JSON_TABLE('{"a\\b":{"a\\b":[1]}}', '$."a\\b"'
		COLUMNS(NESTED PATH '$."a\\b"[*]' COLUMNS(
			v VARCHAR(20) PATH '$."a\\b"' DEFAULT '"a\\b"' ON EMPTY DEFAULT '"c\\d"' ON ERROR))) jt`

	for _, tc := range []struct{ createMode, replayMode, sql string }{
		{"", noBackslashEscapes, strings.ReplaceAll(sql, `\`, `\\`)},
		{noBackslashEscapes, "", sql},
	} {
		t.Run("create="+tc.createMode+"/replay="+tc.replayMode, func(t *testing.T) {
			stmt, err := ParseOneWithSQLMode(t.Context(), tc.sql, 1, tc.createMode)
			require.NoError(t, err)
			defer stmt.Free()
			opts := []tree.FmtCtxOption{tree.WithViewDefinition()}
			if tc.createMode == noBackslashEscapes {
				opts = append(opts, tree.WithNoBackslashEscape())
			}
			formatted := tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
			replayed, err := ParseOneWithSQLMode(t.Context(), formatted, 1, tc.replayMode)
			require.NoError(t, err, "reparse %q", formatted)
			defer replayed.Free()

			spec := jsonTableSpec(t, replayed)
			require.Equal(t, `$."a\\b"`, spec.Path)
			nested := spec.Columns[0]
			require.Equal(t, `$."a\\b"[*]`, nested.Path)
			column := nested.Children[0]
			require.Equal(t, `$."a\\b"`, column.Path)
			require.Equal(t, `"a\\b"`, column.OnEmpty.Default)
			require.Equal(t, `"c\\d"`, column.OnError.Default)
		})
	}
}

func TestJSONTablePolicyWarningsPerStatement(t *testing.T) {
	const reversed = "SELECT jt.n FROM JSON_TABLE('[]', '$[*]' COLUMNS(`n` INT PATH '$' ERROR ON ERROR DEFAULT '7' ON EMPTY, NESTED PATH '$' COLUMNS(v INT PATH '$' NULL ON ERROR NULL ON EMPTY))) jt"
	ctx := context.Background()
	var p MySQLParser

	stmts, err := p.ParseWithSQLMode(ctx, "SELECT 1; "+reversed+"; SELECT 2", 1, "")
	require.NoError(t, err)
	for _, stmt := range stmts {
		defer stmt.Free()
	}
	require.Len(t, stmts, 3)
	require.Equal(t, map[int]uint64{1: 2}, p.JSONTablePolicyWarnings())

	formatted := tree.String(stmts[1], dialect.MYSQL)
	require.Contains(t, formatted, "`n`")
	canonical, err := p.ParseWithSQLMode(ctx, formatted, 1, "")
	require.NoError(t, err)
	require.Len(t, canonical, 1)
	defer canonical[0].Free()
	require.Empty(t, p.JSONTablePolicyWarnings())
	column := jsonTableSpec(t, canonical[0]).Columns[0]
	require.Equal(t, &tree.JSONTableResponse{Action: "default", Default: "7"}, column.OnEmpty)
	require.Equal(t, &tree.JSONTableResponse{Action: "error"}, column.OnError)
}

func TestJSONTablePolicyWarningsWithParseLimits(t *testing.T) {
	const reversed = "SELECT * FROM JSON_TABLE('[]', '$[*]' COLUMNS(n INT PATH '$' ERROR ON ERROR NULL ON EMPTY)) jt"
	longSQL := reversed + "; SELECT 0" + strings.Repeat(", 0", 128)
	ctx := WithParseLimits(t.Context(), ParseLimits{Input: len(longSQL), Tokens: 64, Work: 10000})

	stmts, warnings, err := ParseWithSQLModeAndJSONTablePolicyWarnings(ctx, reversed, 1, "")
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	defer stmts[0].Free()
	require.Equal(t, map[int]uint64{0: 1}, warnings)

	stmts, warnings, err = ParseWithSQLModeAndJSONTablePolicyWarnings(ctx, longSQL, 1, "")
	require.ErrorIs(t, err, ErrParseLimit)
	require.Nil(t, stmts)
	require.Nil(t, warnings)
}

func TestJSONTableRejectsDuplicatePolicies(t *testing.T) {
	for _, sql := range []string{
		`SELECT * FROM JSON_TABLE('[]','$[*]' COLUMNS(n INT PATH '$' NULL ON EMPTY ERROR ON EMPTY)) jt`,
		`SELECT * FROM JSON_TABLE('[]','$[*]' COLUMNS(n INT PATH '$' NULL ON ERROR ERROR ON ERROR)) jt`,
		`SELECT * FROM JSON_TABLE('[]',CAST('$[*]' AS VARCHAR) COLUMNS(n INT PATH '$')) jt`,
		`SELECT * FROM JSON_TABLE('[]','$[*]' COLUMNS(v VARCHAR(20) CHARACTER SET utf8mb4 CHARACTER SET utf8mb4 PATH '$')) jt`,
		`SELECT * FROM JSON_TABLE('[]','$[*]' COLUMNS(v VARCHAR(20) CHARACTER SET PATH '$')) jt`,
	} {
		stmt, err := ParseOne(context.Background(), sql, 1)
		if stmt != nil {
			stmt.Free()
		}
		if err == nil {
			t.Fatalf("unsupported grammar accepted: %s", sql)
		}
	}
}
