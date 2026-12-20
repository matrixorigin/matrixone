// Copyright 2024 Matrix Origin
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

func TestSelectCalcFoundRowsOptionPlacement(t *testing.T) {
	ctx := context.Background()
	for _, valid := range []string{
		"select sql_calc_found_rows 1",
		"select sql_calc_found_rows 1 union all select 2",
		"(select sql_calc_found_rows 1) union select 2",
		"prepare s from 'select sql_calc_found_rows 1'",
		"explain select sql_calc_found_rows 1",
		// COM_STMT_PREPARE wraps the original SQL with this unquoted PREPARE.
		"prepare __mo_stmt_id_1 from explain analyze select sql_calc_found_rows 1 limit 1",
		"prepare __mo_stmt_id_1 from explain analyze select sql_calc_found_rows 1 union all select 2",
		"begin select sql_calc_found_rows 1; select sql_calc_found_rows 2; end",
		"begin if 1 then select sql_calc_found_rows 1; else select sql_calc_found_rows 2; end if; end",
		"begin while 0 do select sql_calc_found_rows 1; end while; end",
	} {
		stmts, err := Parse(ctx, valid, 1)
		require.NoError(t, err, valid)
		require.Len(t, stmts, 1, valid)
		stmts[0].Free()
	}

	for _, tc := range []struct {
		sql     string
		wantErr string
	}{
		{"insert into d select * from (select sql_calc_found_rows 1 as n) as subq", "SQL_CALC_FOUND_ROWS"},
		{"insert into d select (select sql_calc_found_rows 1)", "SQL_CALC_FOUND_ROWS"},
		{"insert into d select 1 union all select sql_calc_found_rows 2", "SQL_CALC_FOUND_ROWS"},
		{"select 1 union select sql_calc_found_rows 2", "SQL_CALC_FOUND_ROWS"},
		{"prepare __mo_stmt_id_1 from explain analyze select 1 union all select sql_calc_found_rows 2", "SQL_CALC_FOUND_ROWS"},
		{"prepare __mo_stmt_id_1 from explain analyze select sql_calc_found_rows 1 union all select sql_calc_found_rows 2", "SQL_CALC_FOUND_ROWS"},
		{"select (select sql_calc_found_rows 1)", "SQL_CALC_FOUND_ROWS"},
		{"select all distinct 1", "ALL and DISTINCT"},
		{"select all distinct sql_calc_found_rows 1", "ALL and DISTINCT"},
		{"begin select (select sql_calc_found_rows 1); select sql_calc_found_rows 2; end", "SQL_CALC_FOUND_ROWS"},
		{"begin select 1 union select sql_calc_found_rows 2; end", "SQL_CALC_FOUND_ROWS"},
		{"with d as (select sql_calc_found_rows 1) select * from d", "SQL_CALC_FOUND_ROWS"},
	} {
		_, err := Parse(ctx, tc.sql, 1)
		require.ErrorContains(t, err, tc.wantErr, tc.sql)
	}
}

func TestCalcFoundRowsParserReuse(t *testing.T) {
	var parser MySQLParser
	ctx := context.Background()
	_, err := parser.Parse(ctx, "select (select sql_calc_found_rows 1)", 1)
	require.ErrorContains(t, err, "SQL_CALC_FOUND_ROWS")
	stmts, err := parser.Parse(ctx, "select distinct sql_calc_found_rows 1; select 2", 1)
	require.NoError(t, err)
	for _, stmt := range stmts {
		defer stmt.Free()
	}
	require.Len(t, stmts, 2)
	first := tree.LeftmostSelectClause(stmts[0])
	require.NotNil(t, first)
	require.True(t, first.Distinct)
	require.NotZero(t, first.Option&tree.QuerySpecOptionSqlCalcFoundRows)
	second := tree.LeftmostSelectClause(stmts[1])
	require.NotNil(t, second)
	require.Zero(t, second.Option&tree.QuerySpecOptionSqlCalcFoundRows)
}

func TestCalcFoundRowsFormatRoundTrip(t *testing.T) {
	stmt, err := ParseOne(t.Context(), "select distinct sql_calc_found_rows 1 limit 1", 1)
	require.NoError(t, err)
	defer stmt.Free()
	sql := tree.String(stmt, dialect.MYSQL)
	parsed, err := ParseOne(t.Context(), sql, 1)
	require.NoError(t, err, sql)
	defer parsed.Free()
	require.Equal(t, tree.LeftmostSelectClause(stmt).Option, tree.LeftmostSelectClause(parsed).Option)
	require.Equal(t, sql, tree.String(parsed, dialect.MYSQL))
}
