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

package plan

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

func TestShowCreateDatabasePreservesDeclaredCharsetCollation(t *testing.T) {
	cases := []struct {
		name      string
		createSQL string
		wantDDL   string
	}{
		{
			name:      "dollar quoted collation",
			createSQL: "CREATE DATABASE test_p6_ddl COLLATE $$utf8mb4_bin$$",
			wantDDL:   "CREATE DATABASE `test_p6_ddl` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin */",
		},
		{
			name:      "explicit utf8mb4_0900_ai_ci",
			createSQL: "CREATE DATABASE test_p6_ddl DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
			wantDDL:   "CREATE DATABASE `test_p6_ddl` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci */",
		},
		{
			name:      "if not exists with charset equals and mixed case",
			createSQL: "CREATE DATABASE IF NOT EXISTS `test_p6_ddl` CHARSET=UTF8MB4 COLLATE=Utf8mb4_General_CI",
			wantDDL:   "CREATE DATABASE `test_p6_ddl` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci */",
		},
		{
			name:      "mysqldump conditional comment",
			createSQL: "CREATE DATABASE `test_p6_ddl` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci */",
			wantDDL:   "CREATE DATABASE `test_p6_ddl` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci */",
		},
		{
			name:      "charset only fills default collation",
			createSQL: "CREATE DATABASE test_p6_ddl CHARACTER SET utf8mb4",
			wantDDL:   "CREATE DATABASE `test_p6_ddl` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci */",
		},
		{
			name:      "collation only derives charset",
			createSQL: "CREATE DATABASE test_p6_ddl COLLATE utf8mb4_bin",
			wantDDL:   "CREATE DATABASE `test_p6_ddl` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin */",
		},
		{
			name:      "undeclared database unchanged",
			createSQL: "CREATE DATABASE test_p6_ddl",
			wantDDL:   "CREATE DATABASE `test_p6_ddl`",
		},
		{
			name:      "empty create sql unchanged",
			createSQL: "",
			wantDDL:   "CREATE DATABASE `test_p6_ddl`",
		},
		{
			name:      "unsupported collation ignored",
			createSQL: "CREATE DATABASE test_p6_ddl CHARACTER SET latin1 COLLATE latin1_swedish_ci",
			wantDDL:   "CREATE DATABASE `test_p6_ddl`",
		},
		{
			name:      "mismatched charset and collation ignored",
			createSQL: "CREATE DATABASE test_p6_ddl CHARACTER SET utf8 COLLATE utf8mb4_0900_ai_ci",
			wantDDL:   "CREATE DATABASE `test_p6_ddl`",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false)
			ctx.DatabaseExistsFunc = func(db string, _ *Snapshot) bool {
				return db == "test_p6_ddl"
			}
			ctx.GetDatabaseCreateSqlFunc = func(db string, _ *Snapshot) (string, error) {
				require.Equal(t, "test_p6_ddl", db)
				return tc.createSQL, nil
			}
			stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, "SHOW CREATE DATABASE test_p6_ddl", 1)
			require.NoError(t, err)

			p, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			q := p.GetQuery()
			if q == nil && p.GetDdl() != nil {
				q = p.GetDdl().GetQuery()
			}
			require.NotNil(t, q)
			last := q.Nodes[q.Steps[len(q.Steps)-1]]
			require.Len(t, last.ProjectList, 2)
			require.Equal(t, "test_p6_ddl", last.ProjectList[0].GetLit().GetSval())
			require.Equal(t, tc.wantDDL, last.ProjectList[1].GetLit().GetSval())
		})
	}
}

func TestBuildCreateDatabasePopulatesSqlFallback(t *testing.T) {
	ctx := NewMockCompilerContext(false)
	stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL,
		"CREATE DATABASE test_p6_ddl DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci", 1)
	require.NoError(t, err)
	cd := stmt.(*tree.CreateDatabase)
	cd.Sql = ""

	p, err := BuildPlan(ctx, cd, false)
	require.NoError(t, err)
	gotSQL := p.GetDdl().GetCreateDatabase().GetSql()
	cs, coll, ok := sysview.ExtractDeclaredDatabaseCharsetCollation(ctx.GetContext(), gotSQL)
	require.True(t, ok)
	require.Equal(t, "utf8mb4", cs)
	require.Equal(t, "utf8mb4_0900_ai_ci", coll)
}

// TestExtractDeclaredDatabaseCharsetCollationNormalization pins the
// normalization contract for the stored CREATE DATABASE text: only a parsable
// CREATE DATABASE with a supported charset/collation pair yields a declared
// pair, utf8mb3 spellings are reported under MySQL's utf8 alias, and every
// other input is reported as "nothing declared" so SHOW CREATE DATABASE falls
// back to the bare DDL.
func TestExtractDeclaredDatabaseCharsetCollationNormalization(t *testing.T) {
	cases := []struct {
		name          string
		createSQL     string
		wantOK        bool
		wantCharset   string
		wantCollation string
	}{
		{name: "whitespace only", createSQL: "   \t"},
		{name: "unparsable text", createSQL: "CREATE DATABASE"},
		{name: "not a create database statement", createSQL: "CREATE TABLE t (a INT)"},
		{name: "options without charset or collation", createSQL: "CREATE DATABASE d ENCRYPTION 'N'"},
		{name: "utf8mb3 charset aliases to utf8", createSQL: "CREATE DATABASE d CHARACTER SET utf8mb3",
			wantOK: true, wantCharset: "utf8", wantCollation: "utf8_general_ci"},
		{name: "utf8mb3 collation aliases to utf8", createSQL: "CREATE DATABASE d COLLATE utf8mb3_bin",
			wantOK: true, wantCharset: "utf8", wantCollation: "utf8_bin"},
		{name: "utf8mb3 charset and collation agree after aliasing",
			createSQL: "CREATE DATABASE d CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci",
			wantOK:    true, wantCharset: "utf8", wantCollation: "utf8_unicode_ci"},
		{name: "utf8mb3 collation conflicts with utf8mb4 charset",
			createSQL: "CREATE DATABASE d CHARACTER SET utf8mb4 COLLATE utf8mb3_general_ci"},
		{name: "unsupported collation without charset", createSQL: "CREATE DATABASE d COLLATE latin1_swedish_ci"},
		{name: "unsupported charset without collation", createSQL: "CREATE DATABASE d CHARACTER SET latin1"},
		{name: "binary charset uses binary collation", createSQL: "CREATE DATABASE d CHARACTER SET binary",
			wantOK: true, wantCharset: "binary", wantCollation: "binary"},
		{name: "last charset option wins", createSQL: "CREATE DATABASE d CHARACTER SET latin1 CHARACTER SET utf8mb4",
			wantOK: true, wantCharset: "utf8mb4", wantCollation: "utf8mb4_0900_ai_ci"},
		{name: "ordinary comment does not override declaration",
			createSQL: "CREATE DATABASE d /* COLLATE utf8mb4_bin */ COLLATE utf8mb4_unicode_ci",
			wantOK:    true, wantCharset: "utf8mb4", wantCollation: "utf8mb4_unicode_ci"},
		{name: "ordinary comment alone declares nothing", createSQL: "CREATE DATABASE d /* COLLATE utf8mb4_bin */"},
		{name: "slash line comment does not declare options",
			createSQL: "CREATE DATABASE d // COLLATE utf8mb4_bin\n  CHARACTER SET utf8mb4",
			wantOK:    true, wantCharset: "utf8mb4", wantCollation: "utf8mb4_0900_ai_ci"},
		{name: "line comment inside executable comment",
			createSQL: "CREATE DATABASE d /*!40100 # COLLATE utf8mb4_bin\n CHARACTER SET utf8 */",
			wantOK:    true, wantCharset: "utf8", wantCollation: "utf8_general_ci"},
		{name: "executable comment declares options",
			createSQL: "CREATE DATABASE /*!32312 IF NOT EXISTS*/ `d` /*!40100 DEFAULT CHARACTER SET utf8 */",
			wantOK:    true, wantCharset: "utf8", wantCollation: "utf8_general_ci"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			charset, collation, ok := sysview.ExtractDeclaredDatabaseCharsetCollation(context.Background(), tc.createSQL)
			require.Equal(t, tc.wantOK, ok)
			require.Equal(t, tc.wantCharset, charset)
			require.Equal(t, tc.wantCollation, collation)
		})
	}
}

// TestShowCreateDatabaseRendersNormalizedOrBareDDL is the SQL witness for the
// normalization above: SHOW CREATE DATABASE renders the aliased utf8 pair for
// a utf8mb3 declaration and the bare DDL when the stored text cannot be used
// (unsupported charset, unparsable text, or a getter error).
func TestShowCreateDatabaseRendersNormalizedOrBareDDL(t *testing.T) {
	cases := []struct {
		name      string
		createSQL string
		getErr    error
		wantDDL   string
	}{
		{
			name:      "utf8mb3 declaration",
			createSQL: "CREATE DATABASE test_p6_ddl CHARACTER SET utf8mb3 COLLATE utf8mb3_bin",
			wantDDL:   "CREATE DATABASE `test_p6_ddl` /*!40100 DEFAULT CHARACTER SET utf8 COLLATE utf8_bin */",
		},
		{
			name:      "unsupported charset only",
			createSQL: "CREATE DATABASE test_p6_ddl CHARACTER SET latin1",
			wantDDL:   "CREATE DATABASE `test_p6_ddl`",
		},
		{
			name:      "unparsable stored text",
			createSQL: "not a statement",
			wantDDL:   "CREATE DATABASE `test_p6_ddl`",
		},
		{
			name:      "getter error",
			createSQL: "CREATE DATABASE test_p6_ddl CHARACTER SET utf8mb4",
			getErr:    moerr.NewInternalErrorNoCtx("catalog unavailable"),
			wantDDL:   "CREATE DATABASE `test_p6_ddl`",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false)
			ctx.DatabaseExistsFunc = func(db string, _ *Snapshot) bool {
				return db == "test_p6_ddl"
			}
			ctx.GetDatabaseCreateSqlFunc = func(db string, _ *Snapshot) (string, error) {
				require.Equal(t, "test_p6_ddl", db)
				return tc.createSQL, tc.getErr
			}
			stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, "SHOW CREATE DATABASE test_p6_ddl", 1)
			require.NoError(t, err)

			p, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			q := p.GetQuery()
			require.NotNil(t, q)
			require.Equal(t, plan.Query_SELECT, q.StmtType)
			last := q.Nodes[q.Steps[len(q.Steps)-1]]
			require.Len(t, last.ProjectList, 2)
			require.Equal(t, "test_p6_ddl", last.ProjectList[0].GetLit().GetSval())
			require.Equal(t, tc.wantDDL, last.ProjectList[1].GetLit().GetSval())
		})
	}
}
