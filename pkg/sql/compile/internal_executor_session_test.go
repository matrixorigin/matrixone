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

package compile

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type testInternalExecutorSession struct{}

func (s *testInternalExecutorSession) GetTempTable(dbName, alias string) (string, bool) {
	return "", false
}

func (s *testInternalExecutorSession) AddTempTable(dbName, alias, realName string) {}

func (s *testInternalExecutorSession) RemoveTempTable(dbName, alias string) {}

func (s *testInternalExecutorSession) RemoveTempTableByRealName(dbName, realName string) {}

func (s *testInternalExecutorSession) GetSqlModeNoAutoValueOnZero() (bool, bool) {
	return false, false
}

func TestAttachInternalExecutorSession(t *testing.T) {
	ctx := context.Background()
	ses := &testInternalExecutorSession{}

	attached := attachInternalExecutorSession(ctx, ses)
	if got := getInternalExecutorSession(attached); got != ses {
		t.Fatalf("expected attached session, got %v", got)
	}
}

func TestAttachInternalExecutorSessionWithNil(t *testing.T) {
	ctx := context.Background()

	attached := attachInternalExecutorSession(ctx, nil)
	if got := getInternalExecutorSession(attached); got != nil {
		t.Fatalf("expected nil session, got %v", got)
	}
}

func TestAttachInternalExecutorRewriteOption(t *testing.T) {
	ctx := context.Background()
	option := &tree.RewriteOption{}
	attached := attachInternalExecutorRewriteOption(ctx, option)
	require.Same(t, option, getInternalExecutorRewriteOption(attached))
	require.Nil(t, getInternalExecutorRewriteOption(nil))
	require.Nil(t, getInternalExecutorRewriteOption(ctx))
	require.Nil(t, getInternalExecutorRewriteOption(attachInternalExecutorRewriteOption(ctx, nil)))

	inner := &tree.Select{}
	middle := &tree.Select{Select: &tree.ParenSelect{Select: inner}}
	insert := &tree.Insert{Rows: &tree.Select{Select: &tree.ParenSelect{Select: middle}}}
	attachRewriteOptionToStatement(insert, option)
	require.Same(t, option, insert.Rows.RewriteOption)
	require.Same(t, option, inner.RewriteOption)
	require.Same(t, option, middle.RewriteOption)
	attachRewriteOptionToStatement(insert, nil)
	require.Same(t, option, insert.Rows.RewriteOption)
	for _, stmt := range []tree.Statement{nil, (*tree.Insert)(nil), &tree.Insert{}, &tree.Select{}} {
		attachRewriteOptionToStatement(stmt, option)
	}
}

func TestInternalExecutorDefaultDatabase(t *testing.T) {
	for _, database := range []string{"mapped_db", "", "mo_catalog"} {
		exec := &txnExecutor{ctx: context.Background(), opts: executor.Options{}.WithDatabase(database)}
		require.Equal(t, database, exec.getDatabase())
	}
	exec := &txnExecutor{database: "original_db", opts: executor.Options{}.WithDatabase("fallback_db")}
	require.Equal(t, "original_db", exec.getDatabase())
	exec.database = ""
	require.Equal(t, "fallback_db", exec.getDatabase())
}

func TestAttachInternalExecutorPrivilegeCheck(t *testing.T) {
	ctx := context.Background()

	if needInternalExecutorPrivilegeCheck(ctx) {
		t.Fatalf("expected privilege-check flag off by default")
	}

	ctx = attachInternalExecutorPrivilegeCheck(ctx)
	if !needInternalExecutorPrivilegeCheck(ctx) {
		t.Fatalf("expected privilege-check flag on")
	}
}

func TestInternalExecutorWarningGeneration(t *testing.T) {
	budget := process.NewWarningDiagnosticBudget(4096)
	warnings := process.NewWarningDiagnosticBatch(2, true, budget)
	ctx := context.Background()
	require.Equal(t, ctx, attachInternalExecutorWarnings(ctx, nil))
	require.Nil(t, getInternalExecutorWarnings(nil))
	require.Nil(t, getInternalExecutorWarnings(ctx))
	ctx = attachInternalExecutorWarnings(ctx, warnings)
	require.Same(t, warnings, getInternalExecutorWarnings(ctx))
	warnings.Discard()
}

func TestInternalNoopUpdateAndCompileReuse(t *testing.T) {
	c, _ := newRunLifecycleCompile(t)
	defer c.Release()
	c.sql = "update sys_daemon_task set task_runner = task_runner where task_id=1"
	(&txnExecutor{}).configureCompile(c, c.sql, executor.StatementOption{})
	c.updateChanged = &atomic.Uint64{}
	owner := &allocationLifecycleOwnerOperator{MockOperator: colexec.NewMockOperator()}
	owner.WithEndOfDataCallback(func() { c.addAffectedRows(1) })
	scope := newScope(Normal)
	scope.Proc, scope.RootOp = c.proc.NewNoContextChildProc(0), owner
	c.scopes = []*Scope{scope}
	c.anal.qry = c.pn.GetQuery()
	result, err := c.Run(0)
	require.NoError(t, err)
	require.EqualValues(t, 1, result.AffectRows)
	require.EqualValues(t, 0, result.Update.Changed)
	require.NoError(t, c.Reset(c.proc, time.Now(), nil, "execute user_update"))
	require.False(t, c.clientFoundRows)
	require.Zero(t, c.getAffectedRows())
}

func TestFoundRowsCompilePoolReset(t *testing.T) {
	c := allocateNewCompile(newIssue27261Process(t))
	opt := executor.StatementOption{}.WithKeepAutoIncrement(42, 7)
	(&txnExecutor{}).configureCompile(c, "delete from t", opt)
	require.True(t, c.clientFoundRows)
	require.Equal(t, uint64(42), c.keepAutoIncrement)
	require.Equal(t, uint32(7), c.keepAutoIncrementEpoch)
	c.updateChanged = &atomic.Uint64{}
	c.insertCounts.source = &atomic.Uint64{}
	pool := &singleCompilePool{}
	c.releaseToPool(pool)
	next := allocateNewCompileFromPool(newIssue27261Process(t), pool)
	defer next.Release()
	require.Same(t, c, next)
	require.False(t, next.clientFoundRows)
	require.Zero(t, next.keepAutoIncrement)
	require.Zero(t, next.keepAutoIncrementEpoch)
	require.Nil(t, next.updateChanged)
	require.Zero(t, next.insertCounts)
}
