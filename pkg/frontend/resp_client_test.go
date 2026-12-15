// Copyright 2021 - 2024 Matrix Origin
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
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
	"go.starlark.net/starlark"
)

func Test_mysqlResp(t *testing.T) {
	var resp *MysqlResp
	resp.SetStr(DBNAME, "test")
	resp.GetStr(DBNAME)
	resp.SetU32(CONNID, 100)
	resp.GetU32(CONNID)
	resp.ResetStatistics()
}

func TestSessionLastAffectedRows(t *testing.T) {
	ses := &Session{}
	require.Equal(t, int64(0), ses.GetLastAffectedRows())

	ses.SetLastAffectedRows(7)
	require.Equal(t, int64(7), ses.GetLastAffectedRows())

	// -1 sentinel used after result-set statements.
	ses.SetLastAffectedRows(-1)
	require.Equal(t, int64(-1), ses.GetLastAffectedRows())
}

func TestRespStatusInsertUsesStatementGeneratedKey(t *testing.T) {
	ses := &Session{
		seqLastValue:  new(string),
		feSessionImpl: feSessionImpl{txnHandler: &TxnHandler{}},
	}
	ses.SetLastInsertID(7)
	proc := &process.Process{Base: &process.BaseProcess{
		LastInsertID:          new(uint64),
		StatementLastInsertID: new(uint64),
	}}
	proc.SetLastInsertID(7)
	proc.SetStatementLastInsertID(0)
	proc.InitSeq()
	writer := &countingMysqlWriter{
		testMysqlWriter: &testMysqlWriter{},
		responses:       make([]*Response, 0, 1),
	}
	resper := NewMysqlResp(writer)
	execCtx := &ExecCtx{
		reqCtx:    context.Background(),
		stmt:      &tree.Insert{},
		proc:      proc,
		runResult: &util.RunResult{AffectRows: 1},
	}

	require.NoError(t, resper.respStatus(ses, execCtx))
	require.Len(t, writer.responses, 1)
	require.Zero(t, writer.responses[0].lastInsertId)
	require.Equal(t, uint64(7), ses.GetLastInsertID())

	proc.SetStatementLastInsertID(11)
	require.NoError(t, resper.respStatus(ses, execCtx))
	require.Len(t, writer.responses, 2)
	require.Equal(t, uint64(11), writer.responses[1].lastInsertId)
	require.Equal(t, uint64(11), ses.GetLastInsertID())
}

func TestRespStatusLoadUsesStatementGeneratedKey(t *testing.T) {
	ses, proc, writer, resper, execCtx := newLastInsertIDHarness(t, 0)
	execCtx.stmt = &tree.Load{}
	ses.SetLastInsertID(7)
	proc.SetLastInsertID(7)

	proc.SetStatementLastInsertID(11)
	require.NoError(t, resper.respStatus(ses, execCtx))
	require.Equal(t, uint64(11), writer.responses[0].lastInsertId)
	require.Equal(t, uint64(11), ses.GetLastInsertID())

	proc.SetStatementLastInsertID(0)
	require.NoError(t, resper.respStatus(ses, execCtx))
	require.Zero(t, writer.responses[1].lastInsertId)
	require.Equal(t, uint64(11), ses.GetLastInsertID())
}

func TestSessionLastFoundRows(t *testing.T) {
	ses := &Session{}
	require.Equal(t, uint64(0), ses.GetLastFoundRows())

	ses.SetLastFoundRows(3)
	require.Equal(t, uint64(3), ses.GetLastFoundRows())
}

func TestRecordLastFoundRows(t *testing.T) {
	newProc := func(previous, returned uint64) *process.Process {
		proc := &process.Process{Base: &process.BaseProcess{}}
		proc.Base.SessionInfo.FoundRows = previous
		proc.Base.SessionInfo.ResultRows = returned
		return proc
	}

	t.Run("plain result set records returned rows", func(t *testing.T) {
		ses := &Session{lastFoundRows: 9}
		proc := newProc(9, 2)
		recordLastFoundRows(ses, &ExecCtx{stmt: &tree.Select{}, proc: proc})
		require.Equal(t, uint64(2), proc.GetFoundRows())
		require.Equal(t, uint64(2), ses.GetLastFoundRows())
	})

	t.Run("sql calc count is not overwritten by limited output", func(t *testing.T) {
		ses := &Session{lastFoundRows: 9}
		proc := newProc(9, 1)
		proc.SetFoundRows(100)
		recordLastFoundRows(ses, &ExecCtx{stmt: &tree.Select{}, proc: proc})
		require.Equal(t, uint64(100), proc.GetFoundRows())
		require.Equal(t, uint64(100), ses.GetLastFoundRows())
	})

	t.Run("status statement preserves preceding count", func(t *testing.T) {
		ses := &Session{lastFoundRows: 7}
		proc := newProc(7, 0)
		recordLastFoundRows(ses, &ExecCtx{stmt: &tree.CreateTable{}, proc: proc})
		require.Equal(t, uint64(7), proc.GetFoundRows())
		require.Equal(t, uint64(7), ses.GetLastFoundRows())
	})

	for _, tc := range []struct {
		name string
		stmt tree.Statement
	}{
		{name: "show warnings", stmt: &tree.ShowWarnings{}},
		{name: "show errors", stmt: &tree.ShowErrors{}},
	} {
		t.Run(tc.name+" preserves preceding count", func(t *testing.T) {
			ses := &Session{lastFoundRows: 7}
			proc := newProc(7, 0)
			recordLastFoundRows(ses, &ExecCtx{stmt: tc.stmt, proc: proc})
			require.Equal(t, uint64(7), proc.GetFoundRows())
			require.Equal(t, uint64(7), ses.GetLastFoundRows())
		})
	}

	t.Run("derived result set preserves preceding count", func(t *testing.T) {
		ses := &Session{lastFoundRows: 7}
		ses.ReplaceDerivedStmt(true)
		proc := newProc(7, 0)
		recordLastFoundRows(ses, &ExecCtx{stmt: &tree.Select{}, proc: proc})
		require.Equal(t, uint64(7), proc.GetFoundRows())
		require.Equal(t, uint64(7), ses.GetLastFoundRows())
	})
}

func TestMarkRowCountFailed(t *testing.T) {
	// session + proc both reset to -1
	ses := &Session{}
	proc := &process.Process{Base: &process.BaseProcess{AffectedRows: new(int64)}}
	ses.SetLastAffectedRows(9)
	proc.SetAffectedRows(9)
	markRowCountFailed(ses, proc)
	require.Equal(t, int64(-1), ses.GetLastAffectedRows())
	require.Equal(t, int64(-1), proc.GetAffectedRows())

	// nil proc is tolerated; the session is still updated. This mirrors the
	// COM_STMT_EXECUTE parse-failure path, which never reaches doComQuery.
	ses2 := &Session{}
	ses2.SetLastAffectedRows(5)
	markRowCountFailed(ses2, nil)
	require.Equal(t, int64(-1), ses2.GetLastAffectedRows())
}

func TestRestoreRowCount(t *testing.T) {
	ses := &Session{}
	proc := &process.Process{Base: &process.BaseProcess{AffectedRows: new(int64)}}
	// A protocol-only command (e.g. DEALLOCATE PREPARE from COM_STMT_CLOSE) just
	// recorded 0; restore the preceding statement's value.
	ses.SetLastAffectedRows(0)
	proc.SetAffectedRows(0)
	restoreRowCount(ses, proc, 7)
	require.Equal(t, int64(7), ses.GetLastAffectedRows())
	require.Equal(t, int64(7), proc.GetAffectedRows())

	// nil proc is tolerated.
	ses2 := &Session{}
	restoreRowCount(ses2, nil, 3)
	require.Equal(t, int64(3), ses2.GetLastAffectedRows())
}

func TestRecordLastAffectedRowsFieldList(t *testing.T) {
	ses := &Session{}
	proc := &process.Process{Base: &process.BaseProcess{AffectedRows: new(int64)}}
	// A prior DML set ROW_COUNT() to 5.
	ses.SetLastAffectedRows(5)
	proc.SetAffectedRows(5)

	// COM_FIELD_LIST terminates its metadata result with EOF and sets ROW_COUNT()
	// to the result-set sentinel.
	execCtx := &ExecCtx{stmt: &InternalCmdFieldList{}, proc: proc}
	recordLastAffectedRows(ses, execCtx)
	require.Equal(t, int64(-1), ses.GetLastAffectedRows())
	require.Equal(t, int64(-1), proc.GetAffectedRows())
}

func TestRecordLastAffectedRows(t *testing.T) {
	cases := []struct {
		name   string
		stmt   tree.Statement
		affect uint64
		want   int64
	}{
		{"insert", &tree.Insert{}, 5, 5},
		{"update", &tree.Update{}, 3, 3},
		{"delete", &tree.Delete{}, 1, 1},
		{"replace", &tree.Replace{}, 2, 2},
		{"load", &tree.Load{}, 7, 7},
		// status-returning select (SELECT ... INTO ...) keeps its affected rows.
		{"select into -> affect", &tree.Select{Ep: &tree.ExportParam{}}, 9, 9},
		// plain result-set select reports -1 regardless of AffectRows.
		{"select -> -1", &tree.Select{}, 4, -1},
		// DDL is a status statement but affects no rows.
		{"ddl -> 0", &tree.CreateTable{}, 0, 0},
		// CALL propagates the final statement's affected rows from the procedure.
		{"call", &tree.CallStmt{}, 6, 6},
	}
	for _, c := range cases {
		ses := &Session{}
		proc := &process.Process{Base: &process.BaseProcess{AffectedRows: new(int64)}}
		execCtx := &ExecCtx{
			stmt:      c.stmt,
			runResult: &util.RunResult{AffectRows: c.affect},
			proc:      proc,
		}
		recordLastAffectedRows(ses, execCtx)
		// Written to both the process (for same-proc multi-statement COM_QUERY)
		// and the session (for the next COM_QUERY).
		require.Equal(t, c.want, proc.GetAffectedRows(), "%s: proc", c.name)
		require.Equal(t, c.want, ses.GetLastAffectedRows(), "%s: session", c.name)
	}
}

func TestAffectedRowsForBackgroundStatement(t *testing.T) {
	cases := []struct {
		name   string
		stmt   tree.Statement
		result *util.RunResult
		want   int64
	}{
		{"insert", &tree.Insert{}, &util.RunResult{AffectRows: 5}, 5},
		{"select", &tree.Select{}, nil, -1},
		{"ddl", &tree.CreateTable{}, &util.RunResult{}, 0},
		{"call", &tree.CallStmt{}, &util.RunResult{AffectRows: 3}, 3},
		{"call without result", &tree.CallStmt{}, nil, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			execCtx := &ExecCtx{stmt: c.stmt, runResult: c.result}
			require.Equal(t, c.want, affectedRowsForStatement(execCtx))
		})
	}
}

func TestInterpreterBackgroundAffectedRows(t *testing.T) {
	back := &backExec{backSes: &backSession{}}
	interpreter := &Interpreter{bh: back}

	interpreter.setAffectedRows(7)
	require.Equal(t, int64(7), interpreter.lastAffectedRows)
	require.Equal(t, int64(7), back.GetLastAffectedRows())

	back.SetLastAffectedRows(-1)
	interpreter.recordAffectedRows()
	require.Equal(t, int64(-1), interpreter.lastAffectedRows)
}

type evalCondBackgroundExec struct {
	BackgroundExec
	rows       int64
	result     []interface{}
	execResult []interface{}
	execErr    error
}

func (e *evalCondBackgroundExec) ClearExecResultSet() {
	e.result = nil
}

func (e *evalCondBackgroundExec) Exec(context.Context, string) error {
	e.rows = -1
	if e.execErr == nil {
		if e.execResult != nil {
			e.result = e.execResult
		} else {
			e.result = []interface{}{&evalCondResult{value: 1}}
		}
	}
	return e.execErr
}

func (e *evalCondBackgroundExec) GetExecResultSet() []interface{} {
	return e.result
}

func (e *evalCondBackgroundExec) GetLastAffectedRows() int64 {
	return e.rows
}

func (e *evalCondBackgroundExec) SetLastAffectedRows(rows int64) {
	e.rows = rows
}

type evalCondResult struct {
	ExecResult
	value    int64
	isNull   bool
	nullErr  error
	int64Err error
}

func (e *evalCondResult) GetRowCount() uint64 {
	return 1
}

func (e *evalCondResult) GetColumnCount() uint64 {
	return 1
}

func (e *evalCondResult) ColumnIsNull(context.Context, uint64, uint64) (bool, error) {
	return e.isNull, e.nullErr
}

func (e *evalCondResult) GetString(context.Context, uint64, uint64) (string, error) {
	return "1", nil
}

func (e *evalCondResult) GetInt64(context.Context, uint64, uint64) (int64, error) {
	return e.value, e.int64Err
}

func TestEvalCondRestoresAffectedRows(t *testing.T) {
	for _, tc := range []struct {
		name    string
		execErr error
	}{
		{name: "success"},
		{name: "failure", execErr: errors.New("condition failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			back := &evalCondBackgroundExec{execErr: tc.execErr}
			varScope := []map[string]interface{}{}
			interpreter := &Interpreter{
				ctx:              context.Background(),
				bh:               back,
				varScope:         &varScope,
				lastAffectedRows: 7,
			}
			back.SetLastAffectedRows(7)

			cond, err := interpreter.EvalCond("1 = 1")
			if tc.execErr != nil {
				require.ErrorIs(t, err, tc.execErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, cond)
			}
			require.Equal(t, int64(7), interpreter.lastAffectedRows)
			require.Equal(t, int64(7), back.GetLastAffectedRows())
		})
	}
}

func TestEvalCondHandlesNullAndPreservesErrors(t *testing.T) {
	nullCheckErr := errors.New("null check failed")
	conversionErr := errors.New("conversion failed")
	for _, tc := range []struct {
		name     string
		value    int64
		isNull   bool
		nullErr  error
		int64Err error
		want     int
		wantErr  error
	}{
		{name: "two", value: 2, want: 2},
		{name: "negative", value: -1, want: -1},
		{name: "zero", value: 0, want: 0},
		{name: "null skips conversion", value: 2, isNull: true, int64Err: conversionErr, want: 0},
		{name: "null check error", nullErr: nullCheckErr, wantErr: nullCheckErr},
		{name: "conversion error", int64Err: conversionErr, wantErr: conversionErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := &evalCondResult{value: tc.value, isNull: tc.isNull, nullErr: tc.nullErr, int64Err: tc.int64Err}
			back := &evalCondBackgroundExec{execResult: []interface{}{result}}
			varScope := []map[string]interface{}{}
			interpreter := &Interpreter{
				ctx:              context.Background(),
				bh:               back,
				varScope:         &varScope,
				lastAffectedRows: 7,
			}
			back.SetLastAffectedRows(7)

			cond, err := interpreter.EvalCond("condition")
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, cond)
			}
			require.Equal(t, int64(7), interpreter.lastAffectedRows)
			require.Equal(t, int64(7), back.GetLastAffectedRows())
		})
	}
}

func TestEvalCondFractionalNumeric(t *testing.T) {
	for _, tc := range []struct {
		name       string
		columnType defines.MysqlType
		value      interface{}
		want       int
		wantErr    bool
	}{
		{name: "float positive", columnType: defines.MYSQL_TYPE_FLOAT, value: float32(0.25), want: 1},
		{name: "float negative", columnType: defines.MYSQL_TYPE_FLOAT, value: float32(-0.25), want: 1},
		{name: "float zero", columnType: defines.MYSQL_TYPE_FLOAT, value: float32(0), want: 0},
		{name: "double positive", columnType: defines.MYSQL_TYPE_DOUBLE, value: float64(0.25), want: 1},
		{name: "double negative", columnType: defines.MYSQL_TYPE_DOUBLE, value: float64(-0.25), want: 1},
		{name: "double zero", columnType: defines.MYSQL_TYPE_DOUBLE, value: float64(0), want: 0},
		{name: "decimal positive", columnType: defines.MYSQL_TYPE_DECIMAL, value: "0.2500000000", want: 1},
		{name: "newdecimal negative", columnType: defines.MYSQL_TYPE_NEWDECIMAL, value: "-0.2500000000", want: 1},
		{name: "decimal zero", columnType: defines.MYSQL_TYPE_DECIMAL, value: "0.0000000000", want: 0},
		{name: "decimal conversion error", columnType: defines.MYSQL_TYPE_NEWDECIMAL, value: "not-a-decimal", wantErr: true},
		{name: "plain string keeps integer conversion", columnType: defines.MYSQL_TYPE_VAR_STRING, value: "0.25", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mrs := &MysqlResultSet{}
			column := &MysqlColumn{}
			column.SetColumnType(tc.columnType)
			mrs.AddColumn(column)
			mrs.AddRow([]interface{}{tc.value})
			back := &evalCondBackgroundExec{execResult: []interface{}{mrs}}
			varScope := []map[string]interface{}{}
			interpreter := &Interpreter{
				ctx:              context.Background(),
				bh:               back,
				varScope:         &varScope,
				lastAffectedRows: 7,
			}
			back.SetLastAffectedRows(7)

			cond, err := interpreter.EvalCond("condition")
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, cond)
			}
			require.Equal(t, int64(7), interpreter.lastAffectedRows)
			require.Equal(t, int64(7), back.GetLastAffectedRows())
		})
	}
}

func TestStarlarkSQLRecordsAffectedRows(t *testing.T) {
	for _, tc := range []struct {
		name    string
		execErr error
	}{
		{name: "success"},
		{name: "failure", execErr: errors.New("sql failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			back := &evalCondBackgroundExec{execErr: tc.execErr}
			interpreter := &Interpreter{
				ctx:              context.Background(),
				bh:               back,
				lastAffectedRows: 7,
			}
			si := &starlarkInterpreter{interp: interpreter}

			value, err := si.moSql(nil, nil, starlark.Tuple{starlark.String("select 1")}, nil)
			require.NoError(t, err)
			require.NotNil(t, value)
			require.Equal(t, int64(-1), interpreter.lastAffectedRows)
		})
	}
}

func TestNestedCallResultsRemainOrdered(t *testing.T) {
	first := &MysqlResultSet{}
	second := &MysqlResultSet{}
	first.AddRow([]interface{}{10})
	second.AddRow([]interface{}{20})
	backSes := &backSession{}
	require.NoError(t, appendNestedCallResults(
		context.Background(),
		backSes,
		[]ExecResult{first, second},
	))
	require.Equal(t, []*MysqlResultSet{first, second}, backSes.allResultSet)
	require.Error(t, appendNestedCallResults(
		context.Background(),
		backSes,
		[]ExecResult{&evalCondResult{}},
	))

	back := &evalCondBackgroundExec{execResult: []interface{}{first, second}}
	varScope := []map[string]interface{}{{}}
	interpreter := &Interpreter{
		ctx:      context.Background(),
		bh:       back,
		varScope: &varScope,
		fmtctx:   tree.NewFmtCtx(dialect.MYSQL),
	}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, "select 1", 1)
	require.NoError(t, err)
	_, err = interpreter.interpret(stmt)
	require.NoError(t, err)
	require.Equal(t, []ExecResult{first, second}, interpreter.result)
}
