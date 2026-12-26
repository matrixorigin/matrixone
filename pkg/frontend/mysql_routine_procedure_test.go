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
	"errors"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

// Feed batches through the procedure output callback, controlling batch
// boundaries independently of CN planning and table layout.
type routineBatchExec struct {
	*backExec
	batches []*batch.Batch
	sql     string
}

func (e *routineBatchExec) UnwrapBackgroundExec() BackgroundExec { return e.backExec }

func (e *routineBatchExec) Exec(ctx context.Context, sql string) error {
	e.sql = sql
	capture := e.backSes.GetOutputCallback(&ExecCtx{reqCtx: ctx})
	for _, bat := range e.batches {
		if err := capture(bat, nil); err != nil {
			return err
		}
	}
	return capture(nil, nil)
}

func TestMySQLRoutineSelectInto(t *testing.T) {
	ctx := t.Context()
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	proc := testutil.NewProcess(t)
	ses.GetTxnCompileCtx().execCtx = &ExecCtx{reqCtx: ctx, proc: proc, ses: ses}
	back := &routineBatchExec{backExec: &backExec{backSes: &backSession{}}}
	scopes := []map[string]any{{"n": int32(11)}, {"d": "5.50"}}
	typeScopes := []map[string]plan.Type{{"n": {Id: int32(types.T_int32)}}, {"d": {Id: int32(types.T_decimal64), Width: 10, Scale: 2}}}
	in := &Interpreter{ctx: ctx, ses: ses, bh: back, varScope: &scopes, varTypeScope: &typeScopes,
		fmtctx: tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))}
	body, err := parsers.ParseOne(ctx, dialect.MYSQL, "begin select id, v into n, d from t order by id; end", 1)
	require.NoError(t, err)
	defer body.Free()
	stmt := body.(*tree.CompoundStmt).Stmts[0]
	row := batch.NewWithSize(2)
	defer row.Clean(proc.Mp())
	row.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), int64(3), 1, proc.Mp())
	require.NoError(t, err)
	row.Vecs[1], err = vector.NewConstFixed(types.T_int32.ToType(), int32(2), 1, proc.Mp())
	require.NoError(t, err)
	row.SetRowCount(1)

	// Reject a second batch without committing the first one.
	back.batches = []*batch.Batch{row, row}
	_, err = in.interpret(stmt)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrSelectIntoRows), "%v", err)
	require.NotContains(t, strings.ToLower(back.sql), "into")
	require.Contains(t, strings.ToLower(back.sql), "order by")
	require.Equal(t, int32(11), scopes[0]["n"])
	require.Equal(t, "5.50", scopes[1]["d"])

	back.batches = nil
	_, err = in.interpret(stmt)
	require.NoError(t, err)
	require.Zero(t, in.lastAffectedRows)
	require.Equal(t, int32(11), scopes[0]["n"])
	require.Equal(t, "5.50", scopes[1]["d"])

	// A new execution of the same AST must install a fresh collector.
	back.batches = []*batch.Batch{row}
	_, err = in.interpret(stmt)
	require.NoError(t, err)
	require.Equal(t, int64(1), in.lastAffectedRows)
	require.Equal(t, int32(3), scopes[0]["n"])
	require.Equal(t, "2.00", scopes[1]["d"])
	require.Empty(t, in.GetResult())

	nulls := batch.NewWithSize(2)
	defer nulls.Clean(proc.Mp())
	nulls.Vecs[0] = vector.NewConstNull(types.T_int32.ToType(), 1, proc.Mp())
	nulls.Vecs[1] = vector.NewConstNull(types.T_decimal64.ToType(), 1, proc.Mp())
	nulls.SetRowCount(1)
	back.batches = []*batch.Batch{nulls}
	_, err = in.interpret(stmt)
	require.NoError(t, err)
	require.Nil(t, scopes[0]["n"])
	require.Nil(t, scopes[1]["d"])
	require.Equal(t, int64(1), in.lastAffectedRows)

	short := batch.NewWithSize(1)
	defer short.Clean(proc.Mp())
	short.Vecs[0] = vector.NewConstNull(types.T_int32.ToType(), 1, proc.Mp())
	short.SetRowCount(1)
	back.batches = []*batch.Batch{short}
	_, err = in.interpret(stmt)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrSelectIntoColumns), "%v", err)

	// Undeclared targets must fail before executing the SELECT.
	delete(scopes[0], "n")
	back.sql = ""
	_, err = in.interpret(stmt)
	require.ErrorContains(t, err, "undeclared variable")
	require.Empty(t, back.sql)
}

func TestMySQLRoutineFailedCommitPreservesOutput(t *testing.T) {
	ctx := t.Context()
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.GetTxnCompileCtx().execCtx = &ExecCtx{reqCtx: ctx, proc: testutil.NewProcess(t), ses: ses}
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "begin set p = 9; end", 1)
	require.NoError(t, err)
	defer stmt.Free()
	back := &backgroundExecTest{}
	back.init()
	commitFailure := errors.New("commit failed")
	back.sql2err["commit;"] = commitFailure
	in := &Interpreter{
		ctx: ctx, ses: ses, bh: back,
		argsMap:  map[string]tree.Expr{"p": tree.NewVarExpr("sink", false, false, nil)},
		argsAttr: map[string]tree.InOutArgType{"p": tree.TYPE_OUT},
		argsType: map[string]plan.Type{"p": {Id: int32(types.T_int32)}},
	}
	require.ErrorIs(t, in.ExecuteSp(stmt, "db", false), commitFailure)
	require.Equal(t, "rollback;", back.executedSQLs[len(back.executedSQLs)-1])
	value, err := ses.lookupUserDefinedVar("sink")
	require.NoError(t, err)
	require.Nil(t, value)
}

func TestMySQLRoutineProcedureCatalog(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	back := &backgroundExecTest{}
	back.init()
	stub := gostub.StubFunc(&NewBackgroundExec, back)
	defer stub.Reset()

	dbSQL, err := getSqlForCheckDatabaseByAccount(ctx, "db")
	require.NoError(t, err)
	back.sql2result[dbSQL] = newMrsForCheckDatabase([][]any{{int64(1)}})
	check := getSqlForCheckProcedureExistence("p", "db")
	back.sql2result[check] = newMrsForPasswordOfUser([][]any{{int64(42)}})
	create := func(sql string) error {
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return InitProcedure(ctx, ses, ses.GetTenantInfo(), stmt.(*tree.CreateProcedure))
	}
	require.NoError(t, create("create procedure if not exists db.p() begin select 2; end"))
	require.Equal(t, []string{"begin;", dbSQL, check, "commit;"}, back.executedSQLs)
	require.Error(t, create("create procedure db.p() begin select 2; end"))
	require.NoError(t, create("create or replace procedure db.p(out out_count int) comment 'it''s here' sql security invoker begin set out_count = 3; end"))
	update := back.executedSQLs[len(back.executedSQLs)-2]
	require.Contains(t, update, "where proc_id = 42")
	require.Contains(t, update, "security_type = 'INVOKER'")
	require.Contains(t, update, "comment = 'it''s here'")
	require.Contains(t, update, "begin set out_count = 3; end")

	back.sql2result[check] = newMrsForPasswordOfUser(nil)
	require.ErrorContains(t, create("create procedure db.p(n int, N int) begin select 1; end"), "duplicate procedure argument")
	require.NoError(t, create("create procedure db.p() begin select 'a\\\\b'; end"))
	insert := back.executedSQLs[len(back.executedSQLs)-2]
	require.Contains(t, insert, "begin select ''a\\\\\\\\b''; end")
}
