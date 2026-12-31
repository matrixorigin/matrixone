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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
	"testing"
)

type booleanDDLContext struct{ CompilerContext }

func (booleanDDLContext) MySQLDDLCompat() bool { return true }

func TestMySQLBooleanColumn(t *testing.T) {
	ctx := NewMockOptimizer(false).CurrentContext()
	stmts, err := mysql.Parse(ctx.GetContext(), "create table t (a boolean, b bool, c tinyint(1), g bool as (c > 0) stored)", 1)
	require.NoError(t, err)
	stmt := stmts[0].(*tree.CreateTable)
	_, defaultAlias := mysqlBooleanColumn(ctx, stmt.Defs[0].(*tree.ColumnTableDef))
	require.False(t, defaultAlias)
	ctx = booleanDDLContext{ctx}
	for i, item := range stmt.Defs {
		col := item.(*tree.ColumnTableDef)
		typ, ok := mysqlBooleanColumn(ctx, col)
		require.Equal(t, i < 2, ok)
		if ok {
			require.Equal(t, int32(types.T_int8), typ.Id)
			require.Equal(t, int32(1), typ.Width)
			native, err := getTypeFromAst(ctx.GetContext(), col.Type)
			require.NoError(t, err)
			require.Equal(t, int32(types.T_bool), native.Id)
		}
	}
	ctx.GetProcess().GetSessionInfo().MatrixOneNativeMode = true
	_, ok := mysqlBooleanColumn(ctx, stmt.Defs[0].(*tree.ColumnTableDef))
	require.False(t, ok)
}

func TestTinyIntOneDisplayWidth(t *testing.T) {
	ctx := NewMockOptimizer(false).CurrentContext()
	stmts, err := mysql.Parse(ctx.GetContext(), "create table t (flag tinyint(1), value_col tinyint)", 1)
	require.NoError(t, err)
	for i, col := range stmts[0].(*tree.CreateTable).Defs {
		typ, err := getTypeFromAst(ctx.GetContext(), col.(*tree.ColumnTableDef).Type)
		require.NoError(t, err)
		require.Equal(t, []int32{1, 8}[i], typ.Width)
		ddl, err := FormatColType(typ)
		require.NoError(t, err)
		require.Equal(t, []string{"TINYINT(1)", "TINYINT"}[i], ddl)
	}
}
