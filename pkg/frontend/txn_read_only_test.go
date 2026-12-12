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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

func parseReadOnlyTestStatement(t *testing.T, sql string) tree.Statement {
	t.Helper()
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err, sql)
	require.Len(t, stmts, 1, sql)
	t.Cleanup(stmts[0].Free)
	return stmts[0]
}

func readOnlyTestSession() *Session {
	ses := newProtectedDatabaseTestSessionWithCurrentDB("testdb")
	ses.tempTables = make(map[tempTableEntry]string)
	ses.tempTablesRev = make(map[tempTableEntry]tempTableEntry)
	ses.prepareStmts = make(map[string]*PrepareStmt)
	ses.txnHandler = &TxnHandler{txnCtx: context.Background(), txnOp: newTestTxnOp(), readOnly: true}
	return ses
}

func TestReadOnlyTransactionWriteAdmission(t *testing.T) {
	ses := readOnlyTestSession()
	ses.AddTempTable("testdb", "tmp", "tmp_real")
	ctx := &ExecCtx{reqCtx: context.Background(), ses: ses}
	input := &UserInput{}

	cases := []struct {
		sql    string
		reject bool
	}{
		{"select * from t", false},
		{"select * from t for update", true},
		{"prepare s from select * from t for update", true},
		{"call debit()", true},
		{"set @x = 1", false},
		{"start transaction read write", false},
		{"commit", false},
		{"rollback", false},
		{"prepare s from select 1", false},
		{"prepare s from insert into t values (1)", true},
		{"insert into t values (1)", true},
		{"replace into t values (1)", true},
		{"update t set a = 1", true},
		{"delete from t", true},
		{"load data infile 'x' into table t", true},
		{"truncate table t", true},
		{"create table t (a int)", true},
		{"create temporary table tmp2 (a int)", true},
		{"drop temporary table tmp", true},
		{"alter table tmp add column b int", true},
		{"insert into tmp values (1)", false},
		{"replace into tmp values (1)", false},
		{"update tmp as x set a = 1", false},
		{"delete from tmp", false},
		// A source alias named tmp is not the session's temporary table.
		{"delete tmp from t as tmp", true},
		// A mixed-source update is conservatively rejected: ownership is not
		// decidable from the table expressions alone.
		{"update tmp join t on tmp.a = t.a set tmp.a = 1", true},
		{"explain analyze insert into t values (1)", true},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			stmt := parseReadOnlyTestStatement(t, tc.sql)
			err := checkReadOnlyTransaction(ses, ctx, input, stmt)
			if !tc.reject {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			moErr, ok := err.(*moerr.Error)
			require.True(t, ok)
			require.Equal(t, moerr.ErrCantExecuteInReadOnlyTransaction, moErr.ErrorCode())
			require.Equal(t, uint16(1792), moErr.MySQLCode())
			require.Equal(t, "25006", moErr.SqlState())
			require.Equal(t, "Cannot execute statement in a READ ONLY transaction.", moErr.Error())
			require.True(t, ses.txnHandler.isReadOnlyAccessMode())
		})
	}
}

func TestReadOnlyTransactionPreparedAndInternalAdmission(t *testing.T) {
	ses := readOnlyTestSession()
	ses.AddTempTable("prepare_db", "tmp", "real_tmp")
	insert := parseReadOnlyTestStatement(t, "insert into tmp values (1)")
	prepared := &PrepareStmt{Name: "s", PrepareStmt: insert, defaultDatabase: "prepare_db"}
	ses.prepareStmts["s"] = prepared
	ctx := &ExecCtx{reqCtx: context.Background(), ses: ses}

	// EXECUTE binds to the database in use at PREPARE, not the new current DB.
	execute := parseReadOnlyTestStatement(t, "execute s")
	require.NoError(t, checkReadOnlyTransaction(ses, ctx, &UserInput{}, execute))
	require.NoError(t, checkReadOnlyTransaction(ses, ctx, &UserInput{isBinaryProtExecute: true, stmtName: "s"}, insert))
	prepared.defaultDatabase = "testdb"
	for _, tc := range []struct {
		input *UserInput
		stmt  tree.Statement
	}{
		{&UserInput{}, execute},
		{&UserInput{isBinaryProtExecute: true, stmtName: "s"}, insert},
	} {
		err := checkReadOnlyTransaction(ses, ctx, tc.input, tc.stmt)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction))
	}

	// Internal SQL is trusted maintenance and must not acquire user-mode policy.
	write := parseReadOnlyTestStatement(t, "insert into t values (1)")
	require.NoError(t, checkReadOnlyTransaction(ses, ctx, &UserInput{isInternalInput: true}, write))
	require.NoError(t, checkReadOnlyTransaction(ses, ctx, &UserInput{internalSQLSource: true}, write))
	ctx.inMigration = true
	require.NoError(t, checkReadOnlyTransaction(ses, ctx, &UserInput{}, write))
	ctx.inMigration = false
	ses.isInternal = true
	require.NoError(t, checkReadOnlyTransaction(ses, ctx, &UserInput{}, write))
}

func TestReadOnlyTransactionPrepareString(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t, ctrl)
	ses.txnHandler.txnOp = newTestTxnOp()
	ses.txnHandler.readOnly = true
	ec := &ExecCtx{reqCtx: ctx, ses: ses, input: &UserInput{}}
	stmt := &tree.PrepareString{Name: "s", Sql: "insert into t values (?)"}
	before := ses.txnHandler.GetTxn()
	_, err := doPrepareString(ses, ec, stmt)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction))
	require.Same(t, before, ses.txnHandler.GetTxn())
}

func TestReadOnlyTransactionUnsupportedSetModes(t *testing.T) {
	ses := readOnlyTestSession()
	// The unsupported setting must fail even without a read-only transaction.
	ses.txnHandler.readOnly = false
	ec := &ExecCtx{reqCtx: context.Background(), ses: ses}
	for _, sql := range []string{
		"set transaction read only",
		"set session transaction read only",
		"set global transaction read only",
		"set session transaction isolation level read committed, read only",
	} {
		t.Run(sql, func(t *testing.T) {
			err := checkReadOnlyTransaction(ses, ec, &UserInput{}, parseReadOnlyTestStatement(t, sql))
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
			require.Equal(t, "not supported: SET TRANSACTION READ ONLY; use START TRANSACTION READ ONLY", err.Error())
		})
	}
	for _, sql := range []string{
		"set transaction read write",
		"set session transaction read write",
		"set global transaction read write",
		"set transaction isolation level read committed",
	} {
		require.NoError(t, checkReadOnlyTransaction(ses, ec, &UserInput{}, parseReadOnlyTestStatement(t, sql)), sql)
	}

	// A stored EXECUTE cannot bypass the rejection; internal SQL stays exempt.
	setting := parseReadOnlyTestStatement(t, "set transaction read only")
	ses.prepareStmts["s"] = &PrepareStmt{Name: "s", PrepareStmt: setting}
	execute := parseReadOnlyTestStatement(t, "execute s")
	err := checkReadOnlyTransaction(ses, ec, &UserInput{}, execute)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	require.NoError(t, checkReadOnlyTransaction(ses, ec, &UserInput{isInternalInput: true}, setting))
}

func TestReadOnlyTransactionUnsupportedVariables(t *testing.T) {
	ses := readOnlyTestSession()
	ec := &ExecCtx{reqCtx: context.Background(), ses: ses, input: &UserInput{}}
	for _, name := range []string{"transaction_read_only", "tx_read_only", "TRANSACTION_READ_ONLY"} {
		for _, value := range []interface{}{int64(1), int8(1), "1", float64(1)} {
			err := unsupportedReadOnlyVariableSetting(ses, ec, name, value)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%s=%v", name, value)
		}
		for _, value := range []interface{}{int64(0), "0", float64(0)} {
			require.NoError(t, unsupportedReadOnlyVariableSetting(ses, ec, name, value), "%s=%v", name, value)
		}
		for _, value := range []interface{}{int64(2), "bad", float64(0.5), nil} {
			err := unsupportedReadOnlyVariableSetting(ses, ec, name, value)
			require.ErrorIs(t, err, errorConvertToIntFailed, "%s=%v", name, value)
		}
	}
	require.NoError(t, unsupportedReadOnlyVariableSetting(ses, ec, "unrelated", int64(1)))
	ec.input.isInternalInput = true
	require.NoError(t, unsupportedReadOnlyVariableSetting(ses, ec, "transaction_read_only", int64(1)))
	ec.input.isInternalInput = false
	ec.input.internalSQLSource = true
	require.NoError(t, unsupportedReadOnlyVariableSetting(ses, ec, "tx_read_only", int64(1)))
	ec.input.internalSQLSource = false
	ec.inMigration = true
	require.NoError(t, unsupportedReadOnlyVariableSetting(ses, ec, "transaction_read_only", int64(1)))
}

func TestReadOnlyTransactionBooleanAssignments(t *testing.T) {
	ses := readOnlyTestSession()
	ec := &ExecCtx{reqCtx: context.Background(), ses: ses, input: &UserInput{}}
	for _, sql := range []string{
		"set session transaction_read_only = true",
		"set session transaction_read_only = (1 = 1)",
		"set session tx_read_only = true",
	} {
		stmt := parseReadOnlyTestStatement(t, sql).(*tree.SetVar)
		got := normalizeReadOnlyVariableBoolean(ses, ec, stmt.Assignments[0], true)
		require.Equal(t, int64(1), got, sql)
		err := unsupportedReadOnlyVariableSetting(ses, ec, stmt.Assignments[0].Name, got)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), sql)
	}
	defaultStmt := parseReadOnlyTestStatement(t, "set session transaction_read_only = default").(*tree.SetVar)
	require.Equal(t, true, normalizeReadOnlyVariableBoolean(ses, ec, defaultStmt.Assignments[0], true))
	userStmt := parseReadOnlyTestStatement(t, "set @transaction_read_only = true").(*tree.SetVar)
	require.Equal(t, true, normalizeReadOnlyVariableBoolean(ses, ec, userStmt.Assignments[0], true))
	sysStmt := parseReadOnlyTestStatement(t, "set session transaction_read_only = true").(*tree.SetVar)
	falseStmt := parseReadOnlyTestStatement(t, "set session transaction_read_only = false").(*tree.SetVar)
	require.Equal(t, int64(0), normalizeReadOnlyVariableBoolean(ses, ec, falseStmt.Assignments[0], false))
	ec.input.isInternalInput = true
	require.Equal(t, true, normalizeReadOnlyVariableBoolean(ses, ec, sysStmt.Assignments[0], true))
}

func TestTransactionAdmissionUnsupportedBoundaries(t *testing.T) {
	ses := readOnlyTestSession()
	ses.txnHandler.readOnly = false
	ec := &ExecCtx{reqCtx: context.Background(), ses: ses}
	check := func(sql string) error {
		return checkReadOnlyTransaction(ses, ec, &UserInput{}, parseReadOnlyTestStatement(t, sql))
	}
	require.NoError(t, check("call debit()"))
	ses.txnHandler.SetOptionBits(OPTION_BEGIN)
	original := ses.txnHandler.GetTxn()
	for _, sql := range []string{"commit and chain", "rollback and chain", "call debit()"} {
		require.True(t, moerr.IsMoErrCode(check(sql), moerr.ErrNotSupported), sql)
		require.Same(t, original, ses.txnHandler.GetTxn())
	}
	require.NoError(t, check("commit and no chain"))
	require.NoError(t, check("rollback"))
	ses.txnHandler.optionBits = 0
	ses.txnHandler.SetOptionBits(OPTION_NOT_AUTOCOMMIT)
	require.Error(t, check("call debit()"))
}

func TestReadOnlyTransactionModeLifetime(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newMockErrSession4(t, ctx, ctrl, func(context.Context, timestamp.Timestamp, ...TxnOption) (client.TxnOperator, error) {
		return newTestTxnOp(), nil
	})
	ec := newTestExecCtx(ctx, ctrl)
	ec.ses = ses
	begin := func(sql string) {
		t.Helper()
		ec.stmt = parseReadOnlyTestStatement(t, sql)
		ec.txnOpt = FeTxnOption{byBegin: true, autoCommit: true}
		require.NoError(t, ses.txnHandler.Create(ec))
	}

	begin("start transaction read only")
	require.True(t, ses.txnHandler.isReadOnlyAccessMode())
	original := ses.txnHandler.GetTxn()
	insert := parseReadOnlyTestStatement(t, "insert into t values (1)")
	err := checkReadOnlyTransaction(ses, ec, &UserInput{}, insert)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction))
	require.Same(t, original, ses.txnHandler.GetTxn(), "admission must not finish the transaction")
	require.NoError(t, checkReadOnlyTransaction(ses, ec, &UserInput{}, parseReadOnlyTestStatement(t, "select 1")))

	// A replacement BEGIN commits the old transaction, then chooses its own mode.
	begin("start transaction read write")
	require.NotSame(t, original, ses.txnHandler.GetTxn())
	require.False(t, ses.txnHandler.isReadOnlyAccessMode())
	require.NoError(t, checkReadOnlyTransaction(ses, ec, &UserInput{}, insert))

	begin("start transaction read only")
	require.True(t, ses.txnHandler.isReadOnlyAccessMode())
	ec.stmt = parseReadOnlyTestStatement(t, "rollback")
	ec.txnOpt = FeTxnOption{byRollback: true, autoCommit: true}
	require.NoError(t, ses.txnHandler.Rollback(ec))
	require.False(t, ses.txnHandler.isReadOnlyAccessMode())

	begin("begin")
	require.False(t, ses.txnHandler.isReadOnlyAccessMode())
	ec.stmt = parseReadOnlyTestStatement(t, "commit")
	ec.txnOpt = FeTxnOption{byCommit: true, autoCommit: true}
	require.NoError(t, ses.txnHandler.Commit(ec))
}
