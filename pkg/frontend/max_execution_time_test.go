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
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestMaxExecutionTimePreservesCancellationAndProcessContext(t *testing.T) {
	parentCtx, cancelParent := context.WithCancel(t.Context())
	defer cancelParent()
	procCtx, cancelProc := context.WithCancel(parentCtx)
	defer cancelProc()
	proc := testutil.NewProcess(t)
	proc.ReplaceTopCtx(procCtx)
	proc.ResetQueryContext()
	ses := &Session{feSessionImpl: feSessionImpl{
		sesSysVars: &SystemVariables{mp: map[string]interface{}{maxExecutionTime: int64(60_000)}},
	}}
	ses.SetFromRealUser(true)
	execCtx := &ExecCtx{reqCtx: parentCtx, proc: proc, input: &UserInput{}, stmt: &tree.Select{}}

	finish, err := startMaxExecutionTimer(ses, execCtx)
	require.NoError(t, err)
	require.NotNil(t, finish)
	require.Same(t, parentCtx, execCtx.reqCtx)
	require.NotNil(t, execCtx.selectExecutionLimit)
	require.NoError(t, startMaxExecutionForPlan(execCtx, maxExecutionTimeTestPlan(plan.Node_PROJECT)))
	require.Same(t, execCtx.reqCtx, proc.GetTopContext())
	require.Same(t, execCtx.reqCtx, proc.Ctx)
	cancelParent()
	require.ErrorIs(t, finish(context.Canceled), context.Canceled)
	require.Same(t, parentCtx, execCtx.reqCtx)
	require.Nil(t, execCtx.selectExecutionLimit)
	require.Same(t, procCtx, proc.GetTopContext())
	require.Same(t, procCtx, proc.Ctx)
}

func TestMaxExecutionTimePlanClassificationAfterDeadline(t *testing.T) {
	deadlock := moerr.NewDeadLockDetectedNoCtx()
	for _, c := range []struct {
		name     string
		nodeType plan.Node_NodeType
		result   error
	}{
		{"deadline", plan.Node_PROJECT, context.DeadlineExceeded},
		{"fatal error wins", plan.Node_PROJECT, deadlock},
		{"successful result stands", plan.Node_PROJECT, nil},
		{"locking plan ignores execution limit", plan.Node_LOCK_OP, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			ses := &Session{feSessionImpl: feSessionImpl{
				sesSysVars: &SystemVariables{mp: map[string]interface{}{maxExecutionTime: int64(60_000)}},
			}}
			ses.SetFromRealUser(true)
			execCtx := &ExecCtx{reqCtx: t.Context(), proc: proc, input: &UserInput{}, stmt: &tree.Select{}}

			finish, err := startMaxExecutionTimer(ses, execCtx)
			require.NoError(t, err)
			execCtx.selectExecutionLimit.deadline = time.Now().Add(-time.Second)
			err = startMaxExecutionForPlan(execCtx, maxExecutionTimeTestPlan(c.nodeType))
			if c.nodeType == plan.Node_LOCK_OP {
				require.NoError(t, err)
				require.Same(t, t.Context(), execCtx.reqCtx)
			} else {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
			got := finish(c.result)
			if c.result == context.DeadlineExceeded {
				require.True(t, moerr.IsMoErrCode(got, moerr.ErrQueryTimeout))
			} else {
				require.Equal(t, c.result, got)
			}
			require.Nil(t, execCtx.selectExecutionLimit)
		})
	}
}

func TestMaxExecutionTimeBindingCancellation(t *testing.T) {
	parent := t.Context()
	proc := testutil.NewProcess(t)
	proc.ReplaceTopCtx(parent)
	execCtx := &ExecCtx{
		reqCtx: parent,
		proc:   proc,
		selectExecutionLimit: &selectExecutionLimit{
			deadline:   time.Now().Add(10 * time.Millisecond),
			timeoutErr: moerr.NewQueryTimeout(parent),
		},
	}
	_, err := withMaxExecutionBinding(execCtx, func() (*plan.Plan, error) {
		compiler := &TxnCompilerContext{execCtx: execCtx}
		ctx := compiler.GetContext()
		require.Same(t, ctx, proc.GetTopContext())
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.Equal(t, execCtx.selectExecutionLimit.deadline, deadline)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
			t.Fatal("catalog lookup did not inherit the statement deadline")
			return nil, nil
		}
	})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrQueryTimeout))
	require.Same(t, parent, execCtx.reqCtx)
	require.Same(t, parent, proc.GetTopContext())
}

func TestMaxExecutionTimeParsedEffectsSkipSpeculativeDeadline(t *testing.T) {
	for _, tc := range []struct {
		sql   string
		timed bool
	}{
		{"select sleep(SAVE_FILE(cast('file:///tmp/example' as datalink), 'data'))", false},
		{"select nextval('seq')", false},
		{"select * from SQL_TVF('select 1') tf", false},
		{"select * from moplugin_table('f', 'file:///plugin.wasm') tf", false},
		{"select * from esql_tvf('select 1') tf", true},
		{"select 'save_file(...)'", true},
		{"select sleep(1) from t", true},
		{"with unused as (select id from t for update) select 1", true},
		{"with unused as (select save_file('a', 'b')) select * from t", true},
		{"with locked_rows as (select id from t for update) select * from locked_rows", false},
		{"with locked_rows as (select id from t for update) select exists(select * from locked_rows)", false},
		{"with locked_rows as (select id from t for update), chained as (select * from locked_rows) select * from chained", false},
		{"with locked_rows as (select id from t for update) select * from db.locked_rows", true},
		{"with unused as (with c as (select id from t for update) select 1) select * from c", true},
		{"(with c as (select id from t for update) select 1) union all select id from c", true},
		{"with c as (select id from t for update) select * from (with c as (select 1 as id) select id from c) q", true},
		{"with c as (select id from t for update) select exists(with c as (select 1 as id) select id from c), exists(select id from c)", false},
		{"select nextval('seq') where exists(with unused as (select id from t for update) select 1)", false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmts, err := mysql.Parse(t.Context(), tc.sql+"; select 1", 0)
			require.NoError(t, err)
			require.Len(t, stmts, 2)
			for i, wantTimed := range []bool{tc.timed, true} {
				writes, deferBinding := parsedSelectEffects(stmts[i].(*tree.Select))
				require.Equal(t, wantTimed, !writes && !deferBinding)
			}
		})
	}
}

func maxExecutionTimeTestPlan(nodeType plan.Node_NodeType) *plan.Plan {
	return &plan.Plan{Plan: &plan.Plan_Query{
		Query: &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0}, Nodes: []*plan.Node{{NodeType: nodeType}}},
	}}
}

func TestMaxExecutionTimeSkipsSyntacticWrites(t *testing.T) {
	for _, stmt := range []tree.SelectStatement{
		&tree.Select{Ep: &tree.ExportParam{}},
		&tree.Select{IsPerform: true},
		&tree.UnionClause{Left: &tree.SelectClause{}, Right: &tree.ParenSelect{Select: &tree.Select{Ep: &tree.ExportParam{}}}},
	} {
		writes, _ := parsedSelectEffects(stmt)
		require.True(t, writes)
	}
}

func TestMaxExecutionTimeClassifiesParsedNestedLocks(t *testing.T) {
	for _, tc := range []struct {
		sql      string
		readOnly bool
	}{
		{"select * from (select id from t for update) as locked", false},
		{"with locked as (select id from t for share) select * from locked", false},
		{"select (select id from t lock in share mode)", false},
		{"select 1 where exists (select id from t for /* row lock */ update)", false},
		{"prepare s from select * from (select id from t for update) as locked", false},
		{"with r as (select id from t) select * from r", true},
		{"select 'for update', 'lock in share mode' /* for share */", true},
		{"select `for update` from t", true},
		{"select substring('abc' from 1 for share) from t", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmts, err := mysql.Parse(t.Context(), tc.sql+"; select 1", 0)
			require.NoError(t, err)
			require.Len(t, stmts, 2)
			stmt := stmts[0]
			if prepared, ok := stmt.(*tree.PrepareStmt); ok {
				stmt = prepared.Stmt
			}
			writes, deferBinding := parsedSelectEffects(stmt.(*tree.Select))
			require.False(t, writes)
			require.Equal(t, !tc.readOnly, deferBinding)
			writes, deferBinding = parsedSelectEffects(stmts[1].(*tree.Select))
			require.False(t, writes || deferBinding)
		})
	}
}
