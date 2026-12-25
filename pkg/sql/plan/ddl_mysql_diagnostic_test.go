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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func requireDDLMySQLDiagnostic(t *testing.T, sql string, code uint16, state, message string) {
	t.Helper()
	_, err := buildSingleStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
	var typed *moerr.Error
	require.ErrorAs(t, err, &typed)
	require.Equal(t, code, typed.MySQLCode())
	require.Equal(t, state, typed.SqlState())
	require.Equal(t, message, typed.Error())
}

func TestDDLColumnLengthMySQLDiagnostic(t *testing.T) {
	for _, tc := range []struct {
		name   string
		sql    string
		column string
	}{
		{name: "create char", sql: "create table invalid_char (id int primary key, CoDe char(256))", column: "CoDe"},
		{name: "create binary", sql: "create table invalid_binary (id int primary key, Digest binary(300))", column: "Digest"},
		{name: "alter add char", sql: "alter table nation add column NoteChar char(256)", column: "NoteChar"},
		{name: "alter add binary", sql: "alter table nation add column NoteBinary binary(300)", column: "NoteBinary"},
		{name: "alter modify char", sql: "alter table nation modify column n_name char(256)", column: "n_name"},
		{name: "alter modify binary", sql: "alter table nation modify column n_name binary(300)", column: "n_name"},
		{name: "alter change char", sql: "alter table nation change column n_name NewChar char(256)", column: "NewChar"},
		{name: "alter change binary", sql: "alter table nation change column n_name NewBinary binary(300)", column: "NewBinary"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireDDLMySQLDiagnostic(
				t,
				tc.sql,
				moerr.ER_TOO_BIG_FIELDLENGTH,
				"42000",
				"Column length too big for column '"+tc.column+"' (max = 255); use BLOB or TEXT instead",
			)
		})
	}
}

func TestDDLColumnLengthBoundaryAndCastControl(t *testing.T) {
	built, err := buildSingleStmt(
		NewMockOptimizer(false, newPlanTestProcess(t)),
		t,
		"create table valid_char_binary (C char(255), B binary(255))",
	)
	require.NoError(t, err)
	tableDef := built.GetDdl().GetCreateTable().TableDef
	for _, tc := range []struct {
		name  string
		typ   types.T
		width int32
	}{
		{name: "c", typ: types.T_char, width: 255},
		{name: "b", typ: types.T_binary, width: 255},
	} {
		col := FindColumn(tableDef.Cols, tc.name)
		require.NotNil(t, col)
		require.Equal(t, int32(tc.typ), col.Typ.Id)
		require.Equal(t, tc.width, col.Typ.Width)
	}

	for _, sql := range []string{
		"alter table nation add column Added255 char(255)",
		"alter table nation modify column n_name char(255)",
		"alter table nation change column n_name Renamed255 binary(255)",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err = buildSingleStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
			require.NoError(t, err)
		})
	}

	// The shared expression/CAST type parser keeps its existing error domain.
	requireDDLMySQLDiagnostic(
		t,
		"select cast('abc' as char(256))",
		1690,
		"22003",
		"data out of range: data type char,  typeLen is over the MaxCharLen: 255",
	)
}

func TestRegularIndexMissingColumnMySQLDiagnostic(t *testing.T) {
	for _, tc := range []struct {
		name   string
		sql    string
		column string
	}{
		{name: "inline regular", sql: "create table invalid_inline_regular (a int, b int, key (MissingRegular))", column: "MissingRegular"},
		{name: "inline unique", sql: "create table invalid_inline_unique (a int, b int, unique key uk (MissingUnique))", column: "MissingUnique"},
		{name: "inline regular later part", sql: "create table invalid_inline_regular_later (a int, b int, key (a, MissingLater))", column: "MissingLater"},
		{name: "inline unique later part", sql: "create table invalid_inline_unique_later (a int, b int, unique key (a, MiXeDUniqueLater))", column: "MiXeDUniqueLater"},
		{name: "create index", sql: "create index idx_missing on nation (MissingCreate)", column: "MissingCreate"},
		{name: "create unique index", sql: "create unique index idx_missing_unique on nation (MissingCreateUnique)", column: "MissingCreateUnique"},
		{name: "create index later part", sql: "create index idx_missing_later on nation (n_nationkey, MiXeDCreateLater)", column: "MiXeDCreateLater"},
		{name: "alter add index", sql: "alter table nation add index idx_alter_missing (MissingAlter)", column: "MissingAlter"},
		{name: "alter add unique index", sql: "alter table nation add unique index idx_alter_unique_missing (MissingAlterUnique)", column: "MissingAlterUnique"},
		{name: "alter add index later part", sql: "alter table nation add index idx_alter_later (n_name, MiXeDAlterLater)", column: "MiXeDAlterLater"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireDDLMySQLDiagnostic(
				t,
				tc.sql,
				moerr.ER_KEY_COLUMN_DOES_NOT_EXIST,
				"42000",
				"Key column '"+tc.column+"' doesn't exist in table",
			)
		})
	}
}

func TestRegularIndexMissingColumnValidControls(t *testing.T) {
	for _, sql := range []string{
		"create table valid_inline_indexes (a int, b int, key(a), unique key(b))",
		"create index idx_valid on nation (n_nationkey, n_name)",
		"create unique index idx_valid_unique on nation (n_regionkey)",
		"alter table nation add index idx_valid_alter (n_comment)",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := buildSingleStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
			require.NoError(t, err)
		})
	}
}
