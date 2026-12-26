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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

// Drive the real nested interpreter and independently control the parent's
// COMMIT. The wire test exercises catalog lookup and statement dispatch.
type nestedRoutineExec struct {
	*backgroundExecTest
	call func(context.Context) error
}

func (e *nestedRoutineExec) ExecWithSQLMode(ctx context.Context, _, _ string) error {
	return e.call(ctx)
}

func (e *nestedRoutineExec) GetExecResultSet() []any { return nil }

func TestMySQLRoutineR2NestedCommit(t *testing.T) {
	ctx := t.Context()
	client := newTestSession(t, gomock.NewController(t))
	defer client.Close()
	client.GetTxnCompileCtx().execCtx = &ExecCtx{reqCtx: ctx, proc: testutil.NewProcess(t), ses: client}
	require.NoError(t, client.SetUserDefinedVar("sink", int32(5), ""))
	call, err := parsers.ParseOne(ctx, dialect.MYSQL, "call p_child(@sink)", 1)
	require.NoError(t, err)
	defer call.Free()
	assign, err := parsers.ParseOne(ctx, dialect.MYSQL, "set p = 9", 1)
	require.NoError(t, err)
	defer assign.Free()

	parent := &procedureExecutionScope{diagnostics: client}
	caller := &backSession{procedure: parent}
	caller.upstream = client
	caller.txnCompileCtx = client.GetTxnCompileCtx()
	caller.txnHandler = client.GetTxnHandler()
	read := func(ses FeSession) any {
		t.Helper()
		v, err := ses.GetUserDefinedVar("sink")
		require.NoError(t, err)
		return v.Value
	}
	exec := &nestedRoutineExec{backgroundExecTest: &backgroundExecTest{}}
	exec.init()
	exec.call = func(ctx context.Context) error {
		childExec := &backgroundExecTest{}
		childExec.init()
		child := &Interpreter{
			ctx: ctx, ses: caller, bh: childExec, procedure: &procedureExecutionScope{diagnostics: client},
			argsMap:  map[string]tree.Expr{"p": call.(*tree.CallStmt).Args[0]},
			argsAttr: map[string]tree.InOutArgType{"p": tree.TYPE_OUT},
			argsType: map[string]plan.Type{"p": {Id: int32(types.T_int32)}},
		}
		require.NoError(t, child.ExecuteSp(assign, "db", true))
		require.NotContains(t, childExec.executedSQLs, "commit;")
		require.Equal(t, int32(9), read(caller))
		require.Equal(t, int32(5), read(client))
		return nil
	}

	outer := &Interpreter{ctx: ctx, ses: client, bh: exec, procedure: parent, fmtctx: tree.NewFmtCtx(dialect.MYSQL)}
	commitFailure := errors.New("injected commit failure")
	exec.sql2err["commit;"] = commitFailure
	require.ErrorIs(t, outer.ExecuteSp(call, "db", false), commitFailure)
	require.Equal(t, "rollback;", exec.executedSQLs[len(exec.executedSQLs)-1])
	require.Equal(t, int32(5), read(client))
	require.Equal(t, int32(5), read(caller))
}

func TestMySQLRoutineR2StarlarkCommit(t *testing.T) {
	ctx := t.Context()
	client := newTestSession(t, gomock.NewController(t))
	defer client.Close()
	require.NoError(t, client.SetUserDefinedVar("n", int64(5), ""))
	parent := &procedureExecutionScope{diagnostics: client}
	caller := &backSession{procedure: parent}
	caller.upstream = client
	exec := &nestedRoutineExec{backgroundExecTest: &backgroundExecTest{}}
	exec.init()
	exec.call = func(ctx context.Context) error {
		childExec := &backgroundExecTest{}
		childExec.init()
		child := &Interpreter{ctx: ctx, ses: caller, bh: childExec, procedure: &procedureExecutionScope{diagnostics: client},
			argsMap:     map[string]tree.Expr{"v": tree.NewVarExpr("n", false, false, nil)},
			argsAttr:    map[string]tree.InOutArgType{"v": tree.TYPE_INOUT},
			outParamMap: make(map[string]any),
		}
		require.NoError(t, child.ExecuteStarlark("out_v = v + 1", "db", true))
		pending, err := caller.GetUserDefinedVar("n")
		require.NoError(t, err)
		require.Equal(t, int64(6), pending.Value)
		return nil
	}
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "call p_star(@n)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	outer := &Interpreter{ctx: ctx, ses: client, bh: exec, procedure: parent, fmtctx: tree.NewFmtCtx(dialect.MYSQL)}
	commitFailure := errors.New("injected commit failure")
	exec.sql2err["commit;"] = commitFailure
	require.ErrorIs(t, outer.ExecuteSp(stmt, "db", false), commitFailure)
	actual, err := client.GetUserDefinedVar("n")
	require.NoError(t, err)
	require.Equal(t, int64(5), actual.Value)
}
