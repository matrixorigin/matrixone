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

package frontend

import (
	"context"
	"fmt"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// routineCatalogResult is a catalog result with the given rows, each a value
// per column; nil is NULL.
func routineCatalogResult(columns int, rows ...[]interface{}) *MysqlResultSet {
	result := &MysqlResultSet{}
	for range columns {
		result.AddColumn(&MysqlColumn{})
	}
	for _, row := range rows {
		result.AddRow(row)
	}
	return result
}

func TestHandleShowCreateRoutine(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	t.Cleanup(ses.Close)
	bh := &backgroundExecTest{}
	bh.init()
	previousExec := NewBackgroundExec
	NewBackgroundExec = func(context.Context, FeSession, ...*BackgroundExecOption) BackgroundExec { return bh }
	t.Cleanup(func() { NewBackgroundExec = previousExec })

	var answer []ExecResult
	var answerErr error
	var queries []string
	previousSQL := ExeSqlInBgSes
	ExeSqlInBgSes = func(_ context.Context, _ BackgroundExec, sql string) ([]ExecResult, error) {
		queries = append(queries, sql)
		return answer, answerErr
	}
	t.Cleanup(func() { ExeSqlInBgSes = previousSQL })

	name := func(db, object string) *tree.ProcedureName {
		prefix := tree.ObjectNamePrefix{SchemaName: tree.Identifier(db), ExplicitSchema: db != ""}
		return tree.NewProcedureName(tree.Identifier(object), prefix)
	}
	show := func(stmt *tree.ShowCreateRoutine) (*MysqlResultSet, error) {
		ses.SetMysqlResultSet(&MysqlResultSet{})
		err := handleShowCreateRoutine(t.Context(), ses, stmt)
		return ses.GetMysqlResultSet(), err
	}

	// No database: neither named nor selected.
	_, err := show(&tree.ShowCreateRoutine{IsFunction: true, Name: name("", "f")})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDB))

	// Two overloads of a function, in the session's database; NULL settings
	// stay NULL.
	ses.SetDatabaseName("d'b")
	answer = []ExecResult{routineCatalogResult(10,
		[]interface{}{"f", `[{"name":"a","type":"int"}]`, "int", "$1 + 1", "sql", "", "", "utf8mb4", "c1", "c2"},
		[]interface{}{"f", `[{"name":"a","type":"varchar"}]`, "varchar", "$1", "sql", "", "", nil, nil, nil},
	)}
	mrs, err := show(&tree.ShowCreateRoutine{IsFunction: true, Name: name("", "f")})
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf(showCreateFunctionSQL, "'d''b'", "'f'"), queries[len(queries)-1])
	require.Equal(t, "Create Function", mrs.Columns[2].Name())
	require.Equal(t, [][]interface{}{
		{"f", "", "CREATE FUNCTION `f`(`a` int) RETURNS int LANGUAGE sql AS '$1 + 1'", "utf8mb4", "c1", "c2"},
		{"f", "", "CREATE FUNCTION `f`(`a` varchar) RETURNS varchar LANGUAGE sql AS '$1'", "", "", ""},
	}, mrs.Data)

	// A procedure in a named database.
	answer = []ExecResult{routineCatalogResult(8,
		[]interface{}{"p", "[]", "sql", "begin select 1; end", "ANSI_QUOTES", "utf8mb4", "c1", "c2"},
	)}
	mrs, err = show(&tree.ShowCreateRoutine{Name: name("db2", "p")})
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf(showCreateProcedureSQL, "'db2'", "'p'"), queries[len(queries)-1])
	require.Equal(t, "Procedure", mrs.Columns[0].Name())
	require.Equal(t, [][]interface{}{
		{"p", "ANSI_QUOTES", "CREATE PROCEDURE `p`() LANGUAGE 'sql' 'begin select 1; end'", "utf8mb4", "c1", "c2"},
	}, mrs.Data)

	// No such routine; an unreadable row; a failed query.
	answer = []ExecResult{routineCatalogResult(8)}
	_, err = show(&tree.ShowCreateRoutine{Name: name("", "nope")})
	require.ErrorContains(t, err, "nope doesn't exist")
	answer = []ExecResult{routineCatalogResult(8, []interface{}{"p", "not json", "sql", "", "", "", "", ""})}
	_, err = show(&tree.ShowCreateRoutine{Name: name("", "p")})
	require.ErrorContains(t, err, "invalid arguments")
	answer, answerErr = nil, moerr.NewInternalErrorNoCtx("catalog unavailable")
	_, err = show(&tree.ShowCreateRoutine{IsFunction: true, Name: name("", "f")})
	require.ErrorContains(t, err, "catalog unavailable")
}

func TestShowCreateRoutineStatement(t *testing.T) {
	stmt := &tree.ShowCreateRoutine{IsFunction: true,
		Name: tree.NewProcedureName("f", tree.ObjectNamePrefix{SchemaName: "src", ExplicitSchema: true})}
	require.Equal(t, "Show Create Function", stmt.GetStatementType())
	require.Equal(t, tree.QueryTypeOth, stmt.GetQueryType())
	require.Equal(t, tree.EXEC_IN_FRONTEND, stmt.StmtKind().ExecLocation())
	require.Equal(t, "Show Create Procedure", (&tree.ShowCreateRoutine{}).GetStatementType())

	// The database a routine is shown from follows a database remap.
	remappable := remapDbInStmt(stmt, remapDbContext{databases: map[string]string{"src": "dst"}})
	require.True(t, remappable)
	require.Equal(t, "dst", string(stmt.Name.Name.SchemaName))
}
