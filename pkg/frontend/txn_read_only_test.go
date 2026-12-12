// Copyright 2021 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestReadOnlyTransactionAdmission(t *testing.T) {
	ctx := context.Background()
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.SetDatabaseName("db")
	ses.AddTempTable("db", "tt", "tmp_1")
	parse := func(sql string) tree.Statement {
		st, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, err, sql)
		t.Cleanup(st.Free)
		return st
	}
	begin := parse("start transaction read only")
	require.True(t, resolveTxnReadOnlyAccessMode(ses, begin))
	require.False(t, resolveTxnReadOnlyAccessMode(ses, parse("begin")))
	th := ses.GetTxnHandler()
	th.txnOp = newTestTxnOp()
	th.txnReadOnly = true
	ec := &ExecCtx{reqCtx: ctx}
	input := &UserInput{}
	for _, sql := range []string{
		"insert into t values (1)", "update t set a = 1", "delete from t",
		"replace into t values (1)", "truncate table t", "create table t(a int)",
		"drop table tt, t", "insert into otherdb.tt values (1)", "explain analyze delete from t",
	} {
		err := enforceReadOnlyTxnAccessMode(ses, ec, input, parse(sql))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction), sql)
		require.Equal(t, uint16(1792), err.(*moerr.Error).MySQLCode())
		require.Equal(t, "25006", err.(*moerr.Error).SqlState())
		require.True(t, th.InActiveTxn())
	}
	for _, sql := range []string{
		"select 1", "commit", "rollback", "explain delete from t", "prepare p from 'insert into t values(1)'",
		"create temporary table tt2(a int)", "insert into tt values (1)", "update tt set a=1", "delete from tt", "drop table tt",
	} {
		require.NoError(t, enforceReadOnlyTxnAccessMode(ses, ec, input, parse(sql)), sql)
	}

	// The current DB has a temporary tt, but PREPARE resolved a persistent tt.
	st, err := parsers.ParseOne(ctx, dialect.MYSQL, "insert into tt values (1)", 1)
	require.NoError(t, err)
	require.NoError(t, ses.SetPrepareStmt(ctx, "p", &PrepareStmt{Name: "p", PrepareStmt: st, defaultDatabase: "otherdb"}))
	require.Error(t, enforceReadOnlyTxnAccessMode(ses, ec, input, parse("execute p")))
	require.Error(t, enforceReadOnlyTxnAccessMode(ses, ec, &UserInput{isBinaryProtExecute: true, stmtName: "p"}, st))
	th.invalidateTxnUnsafe()
	insert := parse("insert into t values (1)")
	require.NoError(t, enforceReadOnlyTxnAccessMode(ses, ec, input, insert))
	require.NoError(t, ses.SetSessionSysVar(ctx, "transaction_read_only", int64(1)))
	require.Error(t, enforceReadOnlyTxnAccessMode(ses, ec, input, insert))
	require.NoError(t, enforceReadOnlyTxnAccessMode(ses, ec, &UserInput{isInternalInput: true}, insert))
	th.txnOp = newTestTxnOp()
	th.txnReadOnly = resolveTxnReadOnlyAccessMode(ses, parse("start transaction read write"))
	require.NoError(t, enforceReadOnlyTxnAccessMode(ses, ec, input, insert))
	th.invalidateTxnUnsafe()
}

func parseReadOnlyStatement(t *testing.T, sql string) tree.Statement {
	t.Helper()
	st, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err, sql)
	t.Cleanup(st.Free)
	return st
}

func TestReviewTransactionScope(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newMockErrSession2(t, ctx, gomock.NewController(t))
	defer ses.Close()
	ec := &ExecCtx{reqCtx: ctx, ses: ses}
	th := ses.GetTxnHandler()
	set := func(sql string) {
		ec.stmt = parseReadOnlyStatement(t, sql)
		require.NoError(t, executeStmtWithWorkspace(ses, nil, ec))
		require.False(t, th.InActiveTxn())
	}
	insert := parseReadOnlyStatement(t, "insert into t values(1)")
	set("set transaction read only")
	require.True(t, ses.hasPendingTxnAccessMode())
	require.Error(t, enforceReadOnlyTxnAccessMode(ses, ec, &UserInput{}, insert))
	require.NoError(t, enforceReadOnlyTxnAccessMode(ses, ec, &UserInput{}, insert))
	for _, sql := range []string{"begin", "start transaction", "select 1"} {
		set("set transaction read only")
		ec.stmt = parseReadOnlyStatement(t, sql)
		_, begin := ec.stmt.(*tree.BeginTransaction)
		ec.txnOpt = FeTxnOption{byBegin: begin, autoCommit: true}
		require.NoError(t, th.Create(ec))
		require.False(t, ses.hasPendingTxnAccessMode())
		require.Error(t, enforceReadOnlyTxnAccessMode(ses, ec, &UserInput{}, insert))
		ec.txnOpt.byRollback = true
		require.NoError(t, th.Rollback(ec))
		require.NoError(t, enforceReadOnlyTxnAccessMode(ses, ec, &UserInput{}, insert))
	}
	set("set session transaction read only")
	require.False(t, ses.hasPendingTxnAccessMode())
	set("set transaction read write")
	require.False(t, resolveTxnReadOnlyAccessMode(ses, insert))
	ec.stmt = insert
	ec.txnOpt = FeTxnOption{autoCommit: true}
	require.NoError(t, th.Create(ec))
	require.NoError(t, th.Commit(ec))
	require.True(t, resolveTxnReadOnlyAccessMode(ses, insert))
	require.False(t, resolveTxnReadOnlyAccessMode(ses, parseReadOnlyStatement(t, "start transaction read write")))
}

func TestReviewUserVariablePreservesTxn(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	th := ses.GetTxnHandler()
	th.txnOp = newTestTxnOp()
	th.txnReadOnly = true
	th.SetOptionBits(OPTION_BEGIN)
	defer th.invalidateTxnUnsafe()
	ec := &ExecCtx{reqCtx: context.Background(), ses: ses, stmt: parseReadOnlyStatement(t, "set @x=1,@y=2")}
	require.NoError(t, th.Commit(ec))
	require.True(t, th.InActiveTxn())
	require.Error(t, enforceReadOnlyTxnAccessMode(ses, ec, &UserInput{}, parseReadOnlyStatement(t, "insert into p values(1)")))
	for _, sql := range []string{"set autocommit=1", "set @x=1,autocommit=1", "drop sequence s"} {
		require.True(t, NeedToBeCommittedInActiveTransaction(parseReadOnlyStatement(t, sql)), sql)
	}
}

func TestReviewTransactionChain(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newMockErrSession2(t, ctx, gomock.NewController(t))
	defer ses.Close()
	th := ses.GetTxnHandler()
	ec := &ExecCtx{reqCtx: ctx, ses: ses, stmt: parseReadOnlyStatement(t, "start transaction read only"), txnOpt: FeTxnOption{byBegin: true, autoCommit: true}}
	require.NoError(t, th.Create(ec))
	for _, sql := range []string{"commit and chain", "rollback and chain", "rollback"} {
		old := th.GetTxn()
		ec.stmt = parseReadOnlyStatement(t, sql)
		_, commit := ec.stmt.(*tree.CommitTransaction)
		ec.txnOpt = FeTxnOption{byCommit: commit, byRollback: !commit}
		require.NoError(t, finishTxnFunc(ses, nil, ec))
		active, ro := th.readOnlyMode()
		require.Equal(t, sql != "rollback", active)
		require.Equal(t, active, ro)
		if active {
			require.NotSame(t, old, th.GetTxn())
			require.True(t, th.OptionBitsIsSet(OPTION_BEGIN))
		}
	}
}

func TestReviewNestedReadOnlyWrites(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	th := ses.GetTxnHandler()
	th.txnOp = newTestTxnOp()
	th.txnReadOnly = true
	defer th.invalidateTxnUnsafe()
	child := newBackSession(ses, nil, "db", nil)
	defer child.Close()
	child.inheritProcedureAccess(ses)
	nested := newBackSession(child, nil, "db", nil)
	defer nested.Close()
	nested.inheritProcedureAccess(child)
	for _, s := range []*backSession{child, nested} {
		require.True(t, s.procedureReadOnly)
		ec := &ExecCtx{reqCtx: t.Context(), ses: s, stmt: parseReadOnlyStatement(t, "insert into p values(1)")}
		err := executeStmtInBack(s, nil, ec)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction))
		require.False(t, statementRequiresPersistentWriteAccess(s, parseReadOnlyStatement(t, "select 1"), "db"))
	}
	err := (&SqlHelper{ses: ses}).CheckDatabaseWrite(context.Background(), "db")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction))
	require.Equal(t, uint16(1792), err.(*moerr.Error).MySQLCode())
}

func TestReviewTemporaryJoinTargets(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.AddTempTable("db", "tmp", "temp_1")
	for sql, write := range map[string]bool{
		"delete tmp from tmp join p on tmp.id=p.id":        false,
		"delete a from tmp a join p b on a.id=b.id":        false,
		"delete from a using tmp a join p b on a.id=b.id":  false,
		"delete tmp from p tmp join tmp t on tmp.id=t.id":  true,
		"delete a,b from tmp a join p b on a.id=b.id":      true,
		"update tmp a join p b on a.id=b.id set a.id=b.id": false,
		"update tmp a join p b on a.id=b.id set b.id=a.id": true,
	} {
		require.Equal(t, write, statementRequiresPersistentWriteAccess(ses, parseReadOnlyStatement(t, sql), "db"), sql)
	}
}

func TestReadOnlyProcedureExecute(t *testing.T) {
	ctx := t.Context()
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.AddTempTable("tmpdb", "p", "tmp_1")
	th := ses.GetTxnHandler()
	th.txnOp = newTestTxnOp()
	th.txnReadOnly = true
	defer th.invalidateTxnUnsafe()

	child := newBackSession(ses, nil, "tmpdb", nil)
	defer child.Close()
	child.respr = &NullResp{database: "tmpdb"}
	child.upstream = ses
	child.inheritProcedureAccess(ses)
	nested := newBackSession(child, nil, "tmpdb", nil)
	defer nested.Close()
	nested.respr = &NullResp{database: "tmpdb"}
	nested.upstream = ses
	nested.inheritProcedureAccess(child)

	prepare := func(db string) {
		st, err := parsers.ParseOne(ctx, dialect.MYSQL, "insert into p values(7)", 1)
		require.NoError(t, err)
		require.NoError(t, ses.SetPrepareStmt(ctx, "s", &PrepareStmt{Name: "s", PrepareStmt: st, defaultDatabase: db}))
	}
	prepare("persistent")
	execute := parseReadOnlyStatement(t, "execute s")
	deallocate := parseReadOnlyStatement(t, "deallocate prepare s")
	for _, back := range []*backSession{child, nested} {
		ec := &ExecCtx{reqCtx: ctx, ses: back, stmt: execute}
		err := executeStmtInBack(back, nil, ec)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction), "%v", err)
		require.Equal(t, uint16(1792), err.(*moerr.Error).MySQLCode())
		require.NoError(t, checkReadOnlyStatement(back, ec, nil, deallocate))
	}
	require.True(t, nested.RemovePrepareStmt("s"))
	ec := &ExecCtx{reqCtx: ctx, ses: nested, stmt: execute}
	require.Error(t, executeStmtInBack(nested, nil, ec))
	prepare("tmpdb")
	nested.SetDatabaseName("persistent")
	require.NoError(t, checkReadOnlyStatement(nested, ec, nil, execute))
}

func TestReadOnlyProcedureExecuteRemap(t *testing.T) {
	for _, tt := range []struct {
		temporary string
		denied    bool
	}{
		{"src", true},
		{"dst", false},
	} {
		t.Run("temporary_"+tt.temporary, func(t *testing.T) {
			ctx := t.Context()
			ses := newTestSession(t, gomock.NewController(t))
			defer ses.Close()
			ses.AddTempTable(tt.temporary, "t", "temp_1")
			back := newBackSession(ses, nil, "caller", nil)
			defer back.Close()
			back.respr = &NullResp{database: "caller"}
			back.upstream = ses
			back.procedureReadOnly = true
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "insert into t values(7)", 1)
			require.NoError(t, err)
			prepared := &PrepareStmt{Name: "s", PrepareStmt: stmt, defaultDatabase: "src", remapDb: map[string]string{"src": "dst"}}
			require.NoError(t, ses.SetPrepareStmt(ctx, "s", prepared))
			ec := &ExecCtx{reqCtx: ctx, ses: back, stmt: parseReadOnlyStatement(t, "execute s")}
			err = checkReadOnlyStatement(back, ec, nil, ec.stmt)
			if tt.denied {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction), "%v", err)
				require.Equal(t, uint16(1792), err.(*moerr.Error).MySQLCode())
				err = executeStmtInBack(back, nil, ec)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction), "%v", err)
			} else {
				require.NoError(t, err)
			}
			ec.remapDb = map[string]string{"caller": "other"}
			compiler := back.GetTxnCompileCtx()
			compiler.SetExecCtx(ec)
			compiler.SetDatabase("caller")
			err = withPreparedPlanningContext(ec, compiler, prepared, func() error {
				require.Equal(t, "dst", compiler.DefaultDatabase())
				return context.Canceled
			})
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, "other", compiler.DefaultDatabase())
		})
	}
}
