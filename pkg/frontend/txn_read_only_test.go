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
