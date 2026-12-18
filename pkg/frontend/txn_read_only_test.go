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
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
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
		"select id from t where id=1 for update", "select * from tt join t on tt.id=t.id for update",
		"create temporary table tt2(a int)", "drop temporary table tt", "drop table tt", "truncate table tt", "alter table tt add v int",
		"drop table tt, t", "insert into otherdb.tt values (1)", "explain analyze delete from t",
		"insert into tt select nextval('s') where false",
		"update tt set a=nextval('s')", "replace into tt values(setval('s','10'))",
		"delete from tt where a=nextval('s')",
		"select NEXTVAL('s')", "select setval('s', 10, false)", "(select nextval('s'))",
		"set @v = nextval('s')", "do 1, @v := setval('s', 10)",
		"select 1 + coalesce(nextval('s'), 0)", "select case when nextval('s') > 1 then 1 else 0 end",
		"select a from t where a in (select nextval('s'))",
		"select x.n from (select setval('s', 10) as n) x",
		"with c as (select nextval('s') as n) select n from c",
		"select 1 union all select nextval('s')", "values row(nextval('s'))",
		"select * from generate_series(1, nextval('s')) g",
		"select a from t join u on a = nextval('s')",
		"select sum(a) over (order by nextval('s')) from t",
		"select a from t order by nextval('s')", "select a from t limit nextval('s')",
		"explain analyze select nextval('s')", "explain phyplan select setval('s', 10)",
	} {
		err := enforceReadOnlyTxnAccessMode(ses, ec, input, parse(sql))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction), sql)
		require.Equal(t, uint16(1792), err.(*moerr.Error).MySQLCode())
		require.Equal(t, "25006", err.(*moerr.Error).SqlState())
		require.True(t, th.InActiveTxn())
	}
	for _, sql := range []string{
		"select 1", "commit", "rollback", "explain delete from t", "prepare p from 'insert into t values(1)'",
		"replace into tt values (1)", "select * from tt for update", "select * from t for share", "select * from t lock in share mode",
		"insert into tt values (1)", "update tt set a=1", "delete from tt",
		"select currval('s'), lastval()", "set @v = currval('s')", "do lastval()",
		"select 'nextval', 'setval'", "explain select nextval('s')", "prepare p from 'select nextval(''s'')'",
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

func TestReadOnlyNestedLockAdmission(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.SetDatabaseName("db")
	ses.AddTempTable("db", "tmp", "temp_1")
	th := ses.GetTxnHandler()
	th.txnOp, th.txnReadOnly = newTestTxnOp(), true
	defer th.invalidateTxnUnsafe()
	ec := &ExecCtx{reqCtx: t.Context(), ses: ses}
	check := func(t *testing.T, st tree.Statement, input *UserInput, denied bool) {
		t.Helper()
		err := enforceReadOnlyTxnAccessMode(ses, ec, input, st)
		if denied {
			var sqlErr *moerr.Error
			require.ErrorAs(t, err, &sqlErr)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction))
			require.Equal(t, uint16(1792), sqlErr.MySQLCode())
			require.Equal(t, "25006", sqlErr.SqlState())
		} else {
			require.NoError(t, err)
		}
		active, readOnly := th.readOnlyMode()
		require.True(t, active && readOnly)
	}
	for _, tc := range []struct {
		sql    string
		denied bool
	}{
		{"set session group_concat_max_len = (select id from perm_t limit 1 for update)", true},
		{"set @a = 1, @b = (select id from perm_t for update)", true},
		{"do @a := 1, (select id from perm_t for update)", true},
		{"select (select id from perm_t for update)", true},
		{"with c as (select id from perm_t for update) select id from c", true},
		{"select 0 union all (select id from perm_t for update)", true},
		{"((select id from perm_t for update))", true},
		{"values row((select id from perm_t for update))", true},
		{"insert into tmp values ((select id from perm_t for update))", true},
		{"update tmp set id = (select id from perm_t for update)", true},
		{"replace into tmp select id from perm_t for update", true},
		{"delete from tmp where id in (select id from perm_t for update)", true},
		{"explain analyze select (select id from perm_t for update)", true},
		{"set @a = (select id from (select id from perm_t) d for update)", true},
		{"set @a = (select id from tmp for update)", false},
		{"set @a = (select id from perm_t for share)", false},
		{"set @a = (select id from perm_t)", false},
		{"select (select id from perm_t) from tmp for update", false},
		{"with c as (select id from tmp) select (select id from c for update)", false},
		{"with c as (select id from tmp) select (select id from db.c for update)", true},
		{"explain select (select id from perm_t for update)", false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			check(t, parseReadOnlyStatement(t, tc.sql), &UserInput{}, tc.denied)
		})
	}

	// PREPARE captures the database and remapping for both EXECUTE protocols.
	for _, tc := range []struct {
		db, sql string
		denied  bool
	}{
		{"otherdb", "set @a = (select id from tmp for update)", true},
		{"src", "set @a = (select id from tmp for update)", false},
		{"otherdb", "set @a = (select id from src.tmp for update)", false},
	} {
		st, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
		require.NoError(t, err)
		require.NoError(t, ses.SetPrepareStmt(t.Context(), "lock_probe", &PrepareStmt{
			Name: "lock_probe", PrepareStmt: st, defaultDatabase: tc.db, remapDb: map[string]string{"src": "db"},
		}))
		check(t, parseReadOnlyStatement(t, "execute lock_probe"), &UserInput{}, tc.denied)
		check(t, st, &UserInput{isBinaryProtExecute: true, stmtName: "lock_probe"}, tc.denied)
		require.True(t, ses.RemovePrepareStmt("lock_probe"))
	}

	st := parseReadOnlyStatement(t, "select id from perm_t for update").(*tree.Select)
	do := &tree.Do{Exprs: []tree.DoExpr{{Expr: &tree.Subquery{Select: st}}}}
	for _, mode := range []tree.SelectLockType{
		tree.SelectLockForUpdate, tree.SelectLockForUpdateNoWait, tree.SelectLockForUpdateWaitN, tree.SelectLockForUpdateSkipLocked,
	} {
		st.SelectLockInfo.LockType = mode
		check(t, do, &UserInput{}, true)
	}
}

func parseReadOnlyStatement(t *testing.T, sql string) tree.Statement {
	t.Helper()
	st, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err, sql)
	t.Cleanup(st.Free)
	return st
}

func TestTxnReadOnlyAssignmentValues(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		value any
		mode  tree.AccessModeType
	}{
		{int64(1), tree.ACCESS_MODE_READ_ONLY},
		{"ON", tree.ACCESS_MODE_READ_ONLY},
		{true, tree.ACCESS_MODE_READ_ONLY},
		{int64(0), tree.ACCESS_MODE_READ_WRITE},
		{"OFF", tree.ACCESS_MODE_READ_WRITE},
		{false, tree.ACCESS_MODE_READ_WRITE},
		{int64(2), tree.ACCESS_MODE_NONE},
		{int64(256), tree.ACCESS_MODE_NONE},
		{"bad", tree.ACCESS_MODE_NONE},
	} {
		mode, err := nextTransactionReadOnlyMode(ctx, "transaction_read_only", tc.value)
		require.Equal(t, tc.mode, mode, "%v", tc.value)
		if tc.mode == tree.ACCESS_MODE_NONE {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrWrongValueForVar), "%v", err)
		} else {
			require.NoError(t, err)
		}
	}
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
	for _, tc := range []struct {
		next, sessionSQL string
		denied           bool
	}{
		{"write", "set session transaction read only", true},
		{"only", "set session transaction read write", false},
	} {
		set("set transaction read " + tc.next)
		set(tc.sessionSQL)
		require.False(t, ses.hasPendingTxnAccessMode())
		ec.stmt = parseReadOnlyStatement(t, "begin")
		ec.txnOpt = FeTxnOption{byBegin: true, autoCommit: true}
		require.NoError(t, th.Create(ec))
		err := enforceReadOnlyTxnAccessMode(ses, ec, &UserInput{}, insert)
		if tc.denied {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction))
			require.Equal(t, uint16(1792), err.(*moerr.Error).MySQLCode())
			require.Equal(t, "25006", err.(*moerr.Error).SqlState())
		} else {
			require.NoError(t, err)
		}
		ec.txnOpt.byRollback = true
		require.NoError(t, th.Rollback(ec))
	}
	set("set transaction read only")
	for _, sql := range []string{"select 1", "select @@transaction_read_only, @@session.tx_read_only",
		"select case when 1=1 then 7 else 8 end", "select 1 as a order by a", "do 1", "do case when true then (select 7) else 8 end"} {
		ec.stmt = parseReadOnlyStatement(t, sql)
		ec.txnOpt = FeTxnOption{autoCommit: false}
		require.NoError(t, th.Create(ec))
		require.True(t, ses.hasPendingTxnAccessMode())
		require.NoError(t, th.Commit(ec))
		require.False(t, th.InActiveTxn())
	}
	for _, sql := range []string{"begin", "start transaction", "select * from t",
		"select case when true then (select a from t) else 0 end", "do (select a from t)"} {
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

func TestTxnReadOnlySessionAssignmentClearsPendingMode(t *testing.T) {
	for _, name := range []string{"transaction_read_only", "tx_read_only"} {
		t.Run(name, func(t *testing.T) {
			ses, wire := newScalarSQLTestSession(t, 48)
			scalarSQL(t, ses, wire, "set transaction read write")
			require.True(t, ses.hasPendingTxnAccessMode())
			scalarSQL(t, ses, wire, "set session "+name+"='ON'")
			require.False(t, ses.hasPendingTxnAccessMode())
			scalarSQL(t, ses, wire, "begin")
			active, readOnly := ses.GetTxnHandler().readOnlyMode()
			require.True(t, active)
			require.True(t, readOnly)
			scalarSQL(t, ses, wire, "set session "+name+"='OFF'")
			active, readOnly = ses.GetTxnHandler().readOnlyMode()
			require.True(t, active)
			require.True(t, readOnly)
			scalarSQL(t, ses, wire, "rollback")
		})
	}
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
		require.False(t, statementRequiresPersistentWriteAccess(s, parseReadOnlyStatement(t, "select 1"), "db", nil, ec))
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
		require.Equal(t, write, statementRequiresPersistentWriteAccess(ses, parseReadOnlyStatement(t, sql), "db", nil, &ExecCtx{}), sql)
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

func TestReadOnlyResolvedTargets(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.SetDatabaseName("db")
	ses.AddTempTable("db", "tmp", "temp_1")
	th := ses.GetTxnHandler()
	th.txnOp = newTestTxnOp()
	th.txnReadOnly = true
	defer th.invalidateTxnUnsafe()
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	compiler := &preparedScalarVectorContext{MockCompilerContext: plan2.NewMockCompilerContext(false), tables: make(map[string]*plan.TableDef)}
	compiler.SetContext(ctx)
	for name, col := range map[string]string{"tmp": "v", "p": "p_col"} {
		def := &plan.TableDef{Name: name, DbName: "db", TblId: 1, IsTemporary: name == "tmp", Cols: []*plan.ColDef{
			{Name: "id", Primary: true, Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}},
			{Name: col, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
		}, Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0, col: 1, catalog.Row_ID: 2}}
		if name == "p" {
			def.TblId = 2
		}
		compiler.tables[name] = def
	}
	for _, tc := range []struct {
		sql    string
		denied bool
	}{
		{"update tmp join p on tmp.id=p.id set v=1", false},
		{"update tmp a join p b on a.id=b.id set v=b.p_col", false},
		{"update tmp join p on tmp.id=p.id set tmp.v=1,p_col=2", true},
		{"update tmp join p on tmp.id=p.id set p_col=1", true},
		{"update tmp join p on tmp.id=p.id set v=1,p_col=2", true},
		{"update tmp join p on tmp.id=p.id set p.p_col=1", true},
		{"select id from tmp for update", false},
		{"select d.id from (select id from tmp) as d for update", false},
		{"with d as (select id from tmp) select id from d for update", false},
		{"explain analyze select d.id from (select id from p for update) as d", true},
		{"insert into tmp select id,p_col from p for update", true},
		{"delete tmp from tmp join p on tmp.id=p.id", false},
		{"delete p from tmp join p on tmp.id=p.id", true},
		{"select id from p for update", true},
		{"select id from p for share", false},
		{"select id from p lock in share mode", false},
		{"create temporary table t2(id int)", true},
		{"alter table tmp add c int", true},
		{"truncate table tmp", true},
		{"drop temporary table tmp", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			st, err := parsers.ParseOne(ctx, dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			require.NoError(t, ses.SetPrepareStmt(ctx, "s", &PrepareStmt{Name: "s", PrepareStmt: st, defaultDatabase: "db"}))
			defer ses.RemovePrepareStmt("s")
			execute := parseReadOnlyStatement(t, "execute s")
			ec := &ExecCtx{reqCtx: ctx, ses: ses}
			for _, mode := range []struct {
				stmt  tree.Statement
				input *UserInput
			}{
				{st, &UserInput{}}, {execute, &UserInput{}}, {st, &UserInput{isBinaryProtExecute: true, stmtName: "s"}},
			} {
				err := enforceReadOnlyTxnAccessMode(ses, ec, mode.input, mode.stmt)
				if err == nil && ec.readOnlyLockCheck {
					p, buildErr := plan2.BuildPlan(compiler, st, mode.stmt == execute || mode.input.isBinaryProtExecute)
					require.NoError(t, buildErr)
					err = ec.checkReadOnlyPlan(p)
				}
				if tc.denied {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction), "%v", err)
					require.Equal(t, uint16(1792), err.(*moerr.Error).MySQLCode())
					require.Equal(t, "25006", err.(*moerr.Error).SqlState())
				} else {
					require.NoError(t, err)
				}
			}
		})
	}
}

func TestReadOnlyPlanBoundary(t *testing.T) {
	ec := &ExecCtx{reqCtx: t.Context(), readOnlyLockCheck: true, readOnlyUpdateTargetCheck: true}
	q := &plan.Query{StmtType: plan.Query_UPDATE}
	p := &plan.Plan{Plan: &plan.Plan_Query{Query: q}}
	denied := func() {
		t.Helper()
		require.True(t, moerr.IsMoErrCode(ec.checkReadOnlyPlan(p), moerr.ErrCantExecuteInReadOnlyTransaction))
	}
	denied()
	tmp := &plan.TableDef{TblId: 1, IsTemporary: true}
	n := &plan.Node{NodeType: plan.Node_MULTI_UPDATE, UpdateCtxList: []*plan.UpdateCtx{{TableDef: tmp}}}
	q.Nodes = []*plan.Node{n}
	require.NoError(t, ec.checkReadOnlyPlan(p))
	n.UpdateCtxList = append(n.UpdateCtxList, &plan.UpdateCtx{TableDef: &plan.TableDef{TblId: 2, Name: "p"}})
	denied()
	idx := n.UpdateCtxList[1].TableDef
	idx.Name = catalog.IndexTableNamePrefix + "test"
	q.Nodes = append(q.Nodes, &plan.Node{NodeType: plan.Node_TABLE_SCAN, TableDef: tmp})
	denied()
	tmp.Indexes = []*plan.IndexDef{{IndexTableName: idx.Name}}
	require.NoError(t, ec.checkReadOnlyPlan(p))
	n.LockTargets = []*plan.LockTarget{{TableId: 2, Mode: lock.LockMode_Exclusive}}
	denied()
	n.LockTargets = nil
	q.StmtType = plan.Query_SELECT
	denied()
	ec.readOnlyUpdateTargetCheck = false
	target := &plan.LockTarget{TableId: 1, Mode: lock.LockMode_Exclusive}
	q.Nodes = []*plan.Node{{NodeType: plan.Node_TABLE_SCAN, TableDef: tmp}, {NodeType: plan.Node_LOCK_OP, LockTargets: []*plan.LockTarget{target}}}
	require.NoError(t, ec.checkReadOnlyPlan(p))
	target.TableId = 2
	denied()
	target.Mode = lock.LockMode_Shared
	require.NoError(t, ec.checkReadOnlyPlan(p))
}

func TestReadOnlyExecutionPlans(t *testing.T) {
	const nested = "select d.id from (select id from p for update) as d"
	ses, prepared, binary, ec := newPreparedExecuteEnv(t, 112)
	defer ses.Close()
	ctrl := gomock.NewController(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	// The fixture supplies table metadata only. Avoid unrelated privilege catalog SQL.
	pu := getPu("")
	pu.StorageEngine, pu.SV.SkipCheckPrivilege = eng, true
	defer func() { pu.StorageEngine, pu.SV.SkipCheckPrivilege = nil, false }()
	db := mock_frontend.NewMockDatabase(ctrl)
	eng.EXPECT().Database(gomock.Any(), "mo_catalog", gomock.Any()).Return(db, nil).AnyTimes()
	db.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
	for i, name := range []string{"tmp", "p"} {
		id := uint64(i + 1)
		def := &plan.TableDef{Name: name, DbName: "mo_catalog", TblId: id, Cols: []*plan.ColDef{
			{Name: "id", Primary: true, Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}},
			{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
		}, Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0, catalog.Row_ID: 1}}
		rel := mock_frontend.NewMockRelation(ctrl)
		db.EXPECT().Relation(gomock.Any(), name, gomock.Any()).Return(rel, nil).AnyTimes()
		rel.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
		rel.EXPECT().GetTableID(gomock.Any()).Return(id).AnyTimes()
		rel.EXPECT().Stats(gomock.Any(), true).Return(nil, nil).AnyTimes()
	}
	th := ses.GetTxnHandler()
	th.storage, th.txnOp, th.txnReadOnly = eng, newTestTxnOp(), true
	defer th.invalidateTxnUnsafe()
	ses.respr = NewMysqlResp(&countingMysqlWriter{testMysqlWriter: &testMysqlWriter{}, strProps: make(map[PropertyID]string)})
	ec.resper = ses.respr
	ses.SetDatabaseName("mo_catalog")
	ses.AddTempTable("mo_catalog", "tmp", "tmp")
	binaryInput := ec.input
	ec.input = &UserInput{}
	denied := func(err error) {
		t.Helper()
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCantExecuteInReadOnlyTransaction), "%v", err)
		require.Equal(t, uint16(1792), err.(*moerr.Error).MySQLCode())
		require.Equal(t, "25006", err.(*moerr.Error).SqlState())
	}
	for _, sql := range []string{"explain analyze " + nested, "insert into tmp select id from p for update"} {
		ec.stmt = parseReadOnlyStatement(t, sql)
		denied(enforceReadOnlyTxnAccessMode(ses, ec, ec.input, ec.stmt))
		cw := InitTxnComputationWrapper(ses, ec.stmt, ec.proc)
		ec.cw = cw
		_, err := cw.Compile(ec, nil)
		denied(err)
		_, err = buildCurrentPlanForCompileRetry(ec.reqCtx, ses, ec.stmt, false)
		denied(err)
	}
	for _, sql := range []string{"select d.id from (select id from tmp) as d for update", "delete tmp from tmp join p on tmp.id=p.id"} {
		ec.stmt = parseReadOnlyStatement(t, sql)
		require.NoError(t, enforceReadOnlyTxnAccessMode(ses, ec, ec.input, ec.stmt), sql)
		_, err := buildCurrentPlanForCompileRetry(ec.reqCtx, ses, ec.stmt, false)
		require.NoError(t, err)
	}
	denied(enforceReadOnlyTxnAccessMode(ses, ec, ec.input, parseReadOnlyStatement(t, "delete p from tmp join p on tmp.id=p.id")))

	// Exercise the prepared-plan guard independently of the earlier AST guard:
	// PREPARE while p resolves to a temporary table, then remove the shadow.
	ses.AddTempTable("mo_catalog", "p", "tmp")
	prepared.Sql, prepared.defaultDatabase = nested, "mo_catalog"
	st, err := parsers.ParseOne(ec.reqCtx, dialect.MYSQL, nested, 1)
	require.NoError(t, err)
	prepared.PrepareStmt.Free()
	prepared.PrepareStmt = st
	prepared.PreparePlan, err = rebuildPreparePlan(ec, ses, prepared, buildPlan)
	require.NoError(t, err)
	binary.stmt, binary.plan = st, prepared.PreparePlan.GetDcl().GetPrepare().Plan
	require.NoError(t, ec.checkReadOnlyPlan(binary.plan))
	prepared.tempTableVersion = ses.GetTempTableVersion()
	ses.RemoveTempTable("mo_catalog", "p")
	ec.cw, ec.input, ec.stmt = binary, binaryInput, st
	denied(enforceReadOnlyTxnAccessMode(ses, ec, ec.input, st))
	_, err = binary.Compile(ec, nil)
	denied(err)
	require.Equal(t, ses.GetTempTableVersion(), prepared.tempTableVersion)
	_, err = buildCurrentPlanForCompileRetry(ec.reqCtx, ses, st, false)
	denied(err)

	// Text EXECUTE selects the refreshed plan via the DCL wrapper.
	execute, err := parsers.ParseOne(ec.reqCtx, dialect.MYSQL, "execute "+prepared.Name, 1)
	require.NoError(t, err)
	textCW := InitTxnComputationWrapper(ses, execute, ec.proc)
	defer textCW.Free()
	ec.cw, ec.input, ec.stmt = textCW, &UserInput{}, execute
	ec.prepareStmt = nil
	denied(enforceReadOnlyTxnAccessMode(ses, ec, ec.input, execute))
	_, err = textCW.Compile(ec, nil)
	denied(err)
}

func TestReadOnlySessionModeDuringTransaction(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	ses := newMockErrSession2(t, ctx, gomock.NewController(t))
	defer ses.Close()
	th := ses.GetTxnHandler()
	ec := &ExecCtx{reqCtx: ctx, ses: ses}
	begin := parseReadOnlyStatement(t, "begin")
	for _, mode := range []string{"only", "write"} {
		ec.stmt, ec.txnOpt = begin, FeTxnOption{byBegin: true, autoCommit: true}
		require.NoError(t, th.Create(ec))
		current := th.GetTxn()
		ec.stmt = parseReadOnlyStatement(t, "set session transaction read "+mode)
		ec.txnOpt = FeTxnOption{}
		require.NoError(t, executeStmtWithWorkspace(ses, nil, ec))
		require.Same(t, current, th.GetTxn())
		active, ro := th.readOnlyMode()
		require.True(t, active)
		require.Equal(t, mode == "write", ro)
		ec.txnOpt.byRollback = true
		require.NoError(t, th.Rollback(ec))
		ec.stmt, ec.txnOpt = begin, FeTxnOption{byBegin: true, autoCommit: true}
		require.NoError(t, th.Create(ec))
		active, ro = th.readOnlyMode()
		require.True(t, active)
		require.Equal(t, mode == "only", ro)
		ec.txnOpt.byRollback = true
		require.NoError(t, th.Rollback(ec))
	}
}

func TestReadOnlyMultiStatementReset(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.SetCmd(COM_QUERY)
	require.NoError(t, ses.SetSessionSysVar(ctx, "transaction_read_only", int64(1)))
	ec := &ExecCtx{reqCtx: ctx, ses: ses, readOnlyUpdateTargetCheck: true}
	require.NoError(t, doComQuery(ses, ec, &UserInput{sql: "set session transaction read write; set session transaction read only"}))
	require.False(t, ec.readOnlyLockCheck)
	require.False(t, ec.readOnlyUpdateTargetCheck)
	require.True(t, resolveTxnReadOnlyAccessMode(ses, parseReadOnlyStatement(t, "begin")))
}

func TestScalarBuiltinsPreservePendingAccessMode(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 57)
	scalarSQL(t, ses, wire, "prepare p_extract from 'select extract(year from cast(? as date))'")
	scalarSQL(t, ses, wire, "prepare p_diff from 'do timestampdiff(day,?,''2020-01-02'')'")
	scalarSQL(t, ses, wire, "set @date_arg='2020-01-01'")
	for _, mode := range []string{"only", "write"} {
		t.Run(mode, func(t *testing.T) {
			defaultValue := "0"
			if mode == "write" {
				defaultValue = "1"
			}
			scalarSQL(t, ses, wire, "set session transaction_read_only="+defaultValue)
			for _, stmt := range []string{
				"select concat('a','b')", "do concat('a','b')", "select coalesce(null, substr('abc', 2))",
				"select extract(year from cast('2020-01-01' as date))",
				"do timestampdiff(day,'2020-01-01','2020-01-02')",
				"do timestampadd(day,1,'2020-01-01')",
				"execute p_extract using @date_arg", "execute p_diff using @date_arg",
			} {
				scalarSQL(t, ses, wire, "set transaction read "+mode)
				scalarSQL(t, ses, wire, stmt)
				require.True(t, ses.hasPendingTxnAccessMode(), stmt)
				scalarSQL(t, ses, wire, "begin")
				active, readOnly := ses.GetTxnHandler().readOnlyMode()
				require.True(t, active)
				require.Equal(t, mode == "only", readOnly)
				scalarSQL(t, ses, wire, "rollback")
			}
		})
	}
	for _, stmt := range []string{
		"select concat(a,'b') from t", "select a from t for update",
		"select concat(nextval('s'),'b')", "do currval('s')",
		"select get_lock('x',0)", "select load_file('x')",
		"select mo_table_rows('d','t')", "select ext_unknown('x')",
	} {
		require.False(t, usesSessionWorkspace(parseReadOnlyStatement(t, stmt)), stmt)
	}
}

func TestTxnReadOnlyMultiAssignmentOrdering(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 58)
	activeMode := func(want bool) {
		t.Helper()
		scalarSQL(t, ses, wire, "begin")
		active, readOnly := ses.GetTxnHandler().readOnlyMode()
		require.True(t, active)
		require.Equal(t, want, readOnly)
		scalarSQL(t, ses, wire, "rollback")
	}
	for _, name := range []string{"transaction_read_only", "tx_read_only"} {
		scalarSQL(t, ses, wire, "set @@"+name+"=0, @@session.transaction_read_only=1")
		require.False(t, ses.hasPendingTxnAccessMode())
		activeMode(true)
		scalarSQL(t, ses, wire, "set @@session."+name+"=1, @@transaction_read_only=0")
		require.True(t, ses.hasPendingTxnAccessMode())
		activeMode(false)
	}
	scalarSQL(t, ses, wire, "set session transaction_read_only=0")
	scalarSQL(t, ses, wire, "set @m=0")
	scalarSQL(t, ses, wire, "set @m=1, @@transaction_read_only=@m")
	activeMode(true)
	scalarSQL(t, ses, wire, "prepare p_mode from 'set @m=?, @@tx_read_only=@m'")
	scalarSQL(t, ses, wire, "set @argument=1, @m=0")
	scalarSQL(t, ses, wire, "execute p_mode using @argument")
	activeMode(true)

	scalarSQL(t, ses, wire, "set transaction read write")
	for _, sql := range []string{
		"set @m=5, @@session.tx_read_only=1, @@transaction_read_only=@m",
		"set @m=0, @@transaction_read_only=@m, @@session.tx_read_only=2",
		"set @@session.tx_read_only=1, @@transaction_read_only=1, @@unknown_session_var=2",
		"set @m=0, @@session.tx_read_only=1, @@transaction_read_only=@m, @@session.time_zone='+15:00'",
	} {
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
		require.Error(t, err)
		require.True(t, ses.hasPendingTxnAccessMode())
		requireScalarText(t, scalarSQL(t, ses, wire, "select @m"), "1")
		requireScalarText(t, scalarSQL(t, ses, wire, "select @@session.transaction_read_only"), "0")
	}
	activeMode(false)
}

func TestTxnReadOnlySetUsesStagedTimeZone(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 59)
	const predicate = "@@transaction_read_only=if(unix_timestamp('2000-01-01 01:00:00')=946684800,1,0)"
	checkMode := func(want bool) {
		t.Helper()
		scalarSQL(t, ses, wire, "begin")
		active, readOnly := ses.GetTxnHandler().readOnlyMode()
		require.True(t, active)
		require.Equal(t, want, readOnly)
		scalarSQL(t, ses, wire, "rollback")
	}
	scalarSQL(t, ses, wire, "set time_zone='+00:00', @@session.transaction_read_only=0")
	scalarSQL(t, ses, wire, "set @@session.time_zone='+01:00', "+predicate)
	checkMode(true)
	scalarSQL(t, ses, wire, "set time_zone='+00:00', @zone_arg='+01:00'")
	scalarSQL(t, ses, wire, "prepare p_zone from 'set @@session.time_zone=?, "+strings.ReplaceAll(predicate, "'", "''")+"'")
	scalarSQL(t, ses, wire, "execute p_zone using @zone_arg")
	checkMode(true)
	scalarSQL(t, ses, wire, "set time_zone='+00:00'")
	scalarSQL(t, ses, wire, "set transaction read write")
	_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte("set @@session.time_zone='+01:00', "+predicate+", @@unknown_session_var=1"))
	require.Error(t, err)
	require.Same(t, ses.GetTimeZone(), ses.GetProc().GetSessionInfo().TimeZone)
	requireScalarText(t, scalarSQL(t, ses, wire, "select @@session.time_zone"), "+00:00")
	requireScalarText(t, scalarSQL(t, ses, wire, "select unix_timestamp('2000-01-01 01:00:00')"), "946688400")
	require.True(t, ses.hasPendingTxnAccessMode())
	checkMode(false)

	scalarSQL(t, ses, wire, "set sql_mode='', @@session.transaction_read_only=0")
	scalarSQL(t, ses, wire, "set sql_mode='NO_UNSIGNED_SUBTRACTION', @@transaction_read_only=if(cast(0 as unsigned)-1=-1,1,0)")
	checkMode(true)
}
